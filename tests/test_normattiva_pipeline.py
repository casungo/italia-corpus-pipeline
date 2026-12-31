from __future__ import annotations

import base64
import gzip
import hashlib
import io
import json
import logging
import shutil
import sqlite3
import subprocess
import sys
import zipfile
import zlib
from dataclasses import replace
from pathlib import Path

import pytest

from italia_corpus.akn import AKN_NS, akn_xml_to_markdown
from italia_corpus import converter
from italia_corpus.converter import (
    ConversionError, ConversionReport, discover_candidate, discover_candidates, render_candidates,
    select_canonical,
)
from italia_corpus.cli import main as cli_main
from italia_corpus import __main__ as pipeline_cli
from italia_corpus import git_ops
from italia_corpus import normattiva_pipeline as pipeline
from italia_corpus.snapshot import (
    QualityGateError, SCHEMA_VERSION, build_legacy_archive, build_sqlite, safe_extract_zip,
    validate_report,
    validate_required_coverage, write_indexes,
)
from italia_corpus.git_ops import push_snapshot, stage_snapshot

FIXTURES = Path(__file__).parent / "fixtures"


def test_codes_include_substantive_attached_articles() -> None:
    index = {
        "urn:nir:stato:regio.decreto:1930-10-19;1398": "atti/030U1398.md",
        "urn:nir:stato:regio.decreto:1942-03-16;262": "atti/042U0262.md",
    }
    _, penal, stats = akn_xml_to_markdown(
        (FIXTURES / "codice_penale.xml").read_text(encoding="utf-8"),
        index,
        "atti/030U1398.md",
    )
    _, civil, _ = akn_xml_to_markdown(
        (FIXTURES / "codice_civile.xml").read_text(encoding="utf-8"),
        index,
        "atti/042U0262.md",
    )
    assert '<a id="art-575" data-akn-name="article"></a>' in penal and "Chiunque cagiona la morte" in penal
    assert "Capacità giuridica" in civil and stats.articles == 2


def test_normattiva_doc_attachments_are_articles() -> None:
    source = """<akomaNtoso xmlns="http://docs.oasis-open.org/legaldocml/ns/akn/3.0">
      <act><attachments><attachment><doc name="Codice Penale-art. 575">
        <mainBody><p>Chiunque cagiona la morte.</p></mainBody>
      </doc></attachment></attachments></act>
    </akomaNtoso>"""
    _, markdown, stats = akn_xml_to_markdown(source, {}, "atti/030U1398.md")
    assert '<a id="art-575" data-akn-name="article"></a>' in markdown
    assert stats.articles == 1


def test_two_pass_output_is_order_independent(tmp_path: Path) -> None:
    roots = [("zeta", "O", FIXTURES), ("alfa", "V", FIXTURES)]
    outputs = []
    for number, collections in enumerate((roots, list(reversed(roots)))):
        report = ConversionReport()
        chosen = select_canonical(discover_candidates(collections, report), report)
        output = tmp_path / str(number)
        render_candidates(chosen, output, report)
        outputs.append({p.relative_to(output): p.read_bytes() for p in output.rglob("*.md")})
    assert outputs[0] == outputs[1]


def test_canonical_collection_priority_precedes_article_count() -> None:
    report = ConversionReport()
    primary = discover_candidate(
        "Codici", "V", "primary.xml", (FIXTURES / "codice_civile.xml").read_bytes(), report
    )
    assert primary is not None
    larger = replace(primary, collection="Altro", source_articles=999, source="larger.xml")
    assert select_canonical([larger, primary], report) == [primary]


def test_complex_structure_table_list_and_stable_fragment() -> None:
    index = {
        "urn:nir:stato:legge:2020-01-01;1": "atti/020G0001.md",
        "urn:nir:stato:regio.decreto:1930-10-19;1398": "atti/030U1398.md",
    }
    _, markdown, stats = akn_xml_to_markdown(
        (FIXTURES / "complex.xml").read_text(encoding="utf-8"), index, "atti/020G0001.md"
    )
    assert "030U1398.md#art-575" in markdown
    assert "| Voce | Valore |" in markdown
    assert "Primo elemento" in markdown
    assert stats.internal_links == 1


def test_temporal_attachment_abrogation_and_deep_lists_golden() -> None:
    _, markdown, stats = akn_xml_to_markdown(
        (FIXTURES / "temporal.xml").read_text(encoding="utf-8"),
        {"urn:nir:stato:legge:2020-01-01;9": "atti/020G0009.md"},
        "atti/020G0009.md", "M",
    )
    assert '<a id="art-1" data-akn-name="article" data-valid-from="2020-01-01" data-valid-to="2022-01-01"></a>' in markdown
    assert '<a id="art-1-v2" data-akn-name="article" data-valid-from="2022-01-01"></a>' in markdown
    assert "Testo abrogato" in markdown and "Livello tre" in markdown
    assert "Contenuto allegato" in markdown
    assert "schema_version: 4" in markdown
    assert stats.article_intervals[:2] == [
        {"anchor": "art-1", "valid_from": "2020-01-01", "valid_to": "2022-01-01"},
        {"anchor": "art-1-v2", "valid_from": "2022-01-01", "valid_to": None},
    ]


def test_safe_extract_rejects_zip_slip_and_symlink(tmp_path: Path) -> None:
    stream = io.BytesIO()
    with zipfile.ZipFile(stream, "w") as archive:
        archive.writestr("../escape", "bad")
    with zipfile.ZipFile(stream) as archive, pytest.raises(QualityGateError):
        safe_extract_zip(archive, tmp_path)
    assert not (tmp_path.parent / "escape").exists()


def test_safe_extract_rejects_existing_destination_symlink(tmp_path: Path) -> None:
    destination = tmp_path / "destination"
    destination.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    try:
        (destination / "nested").symlink_to(outside, target_is_directory=True)
    except OSError:
        pytest.skip("symlinks unavailable")
    stream = io.BytesIO()
    with zipfile.ZipFile(stream, "w") as archive:
        archive.writestr("nested/probe.xml", "bad")
    with zipfile.ZipFile(stream) as archive, pytest.raises(QualityGateError):
        safe_extract_zip(archive, destination)
    assert not (outside / "probe.xml").exists()


def test_one_xml_can_be_discovered_directly_from_zip_bytes() -> None:
    report = ConversionReport()
    candidate = discover_candidate(
        "Codici", "V", "nested/codice.xml", (FIXTURES / "codice_civile.xml").read_bytes(), report
    )
    assert candidate is not None
    assert candidate.metadata.codice_redazionale == "042U0262"
    assert report.xml_received == 1


def test_truncated_member_is_recovered_from_direct_akn(monkeypatch) -> None:
    monkeypatch.setattr(
        pipeline,
        "_fetch_direct_akn",
        lambda *args: (FIXTURES / "codice_civile.xml").read_bytes(),
    )

    recovered = pipeline._recover_truncated_member(
        object(),
        "Regi decreti",
        "REGIO DECRETO_19420316_262/1942-04-04_042U0262_VIGENZA_2026-08-10_V0.xml",
        "2026-08-10",
    )

    assert recovered is not None
    candidate, report = recovered
    assert candidate.source_format == "V"
    assert candidate.metadata.codice_redazionale == "042U0262"
    assert report.errors == []


def test_direct_akn_recovery_persists_its_xml_source(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr(
        pipeline,
        "_fetch_direct_akn",
        lambda *args: (FIXTURES / "codice_civile.xml").read_bytes(),
    )

    recovery_cache = tmp_path / "recovery.xml"
    recovered = pipeline._recover_truncated_member(
        object(),
        "Regi decreti",
        "REGIO DECRETO_19420316_262/1942-04-04_042U0262_VIGENZA_2026-08-10_V0.xml",
        "2026-08-10",
        recovery_cache,
    )

    assert recovered is not None
    candidate, _ = recovered
    assert candidate.content is None
    assert candidate.xml_path == recovery_cache
    assert recovery_cache.read_text(encoding="utf-8") == (FIXTURES / "codice_civile.xml").read_text(
        encoding="utf-8"
    )


def test_direct_akn_uses_snapshot_identity_and_referer() -> None:
    detail_url = "https://www.normattiva.it/atto/caricaDettaglioAtto?resolved=1"

    class Response:
        def __init__(
            self, url: str, content: bytes, error: Exception | None = None
        ) -> None:
            self.url = url
            self.content = content
            self.error = error

        def raise_for_status(self) -> None:
            if self.error:
                raise self.error

    class Session:
        def __init__(self, responses: list[Response]) -> None:
            self.responses = responses
            self.calls = []

        def get(
            self, url: str, *, params: dict, headers: dict | None = None, timeout: int
        ) -> Response:
            self.calls.append((url, params, headers, timeout))
            return self.responses.pop(0)

    session = Session([
        Response(detail_url, b""),
        Response(pipeline.NORMATTIVA_AKN_URL, b"<akomaNtoso/>"),
    ])
    source = "REGIO DECRETO_19420316_262/1942-04-04_042U0262_VIGENZA_2026-08-10_V0.xml"

    assert pipeline._fetch_direct_akn(session, source, "2026-08-10") == b"<akomaNtoso/>"
    assert session.calls == [
        (pipeline.NORMATTIVA_DETAIL_URL, {
            "atto.dataPubblicazioneGazzetta": "1942-04-04",
            "atto.codiceRedazionale": "042U0262",
            "atto.articolo.numero": "0",
            "atto.articolo.sottoArticolo": "1",
            "atto.articolo.sottoArticolo1": "0",
        }, None, pipeline.DOWNLOAD_TIMEOUT),
        (pipeline.NORMATTIVA_AKN_URL, {
            "dataGU": "19420404",
            "codiceRedaz": "042U0262",
            "dataVigenza": "20260810",
        }, {"Referer": detail_url}, pipeline.DOWNLOAD_TIMEOUT),
    ]


def test_direct_akn_recovery_fails_closed_on_http_error(monkeypatch) -> None:
    class Response:
        def __init__(self, url: str, error: Exception | None = None) -> None:
            self.url = url
            self.content = b""
            self.error = error

        def raise_for_status(self) -> None:
            if self.error:
                raise self.error

    class Session:
        def __init__(self) -> None:
            self.calls = []
            self.responses = [
                Response(pipeline.NORMATTIVA_DETAIL_URL),
                Response(
                    pipeline.NORMATTIVA_AKN_URL,
                    pipeline.requests.HTTPError("upstream unavailable"),
                ),
            ]

        def get(self, url: str, **kwargs) -> Response:
            self.calls.append((url, kwargs))
            return self.responses.pop(0)

    monkeypatch.setattr(pipeline, "DOWNLOAD_MAX_ATTEMPTS", 1)
    source = "REGIO DECRETO_19420316_262/1942-04-04_042U0262_VIGENZA_2026-08-10_V0.xml"

    session = Session()
    assert pipeline._recover_truncated_member(session, "Regi decreti", source, "2026-08-10") is None
    assert [url for url, _ in session.calls] == [
        pipeline.NORMATTIVA_DETAIL_URL,
        pipeline.NORMATTIVA_AKN_URL,
    ]


def test_base64_payload_is_decoded_only_when_it_is_valid_akn() -> None:
    report = ConversionReport()
    payload = base64.b64encode(b"<html><body>not AKN</body></html>")
    assert discover_candidate("Decreti Legislativi", "V", "007X0246.xml", payload, report) is None
    assert report.skipped == 1
    assert report.errors[0].message == "base64-wrapped HTML, not AKN XML"

    report = ConversionReport()
    payload = base64.b64encode((FIXTURES / "codice_civile.xml").read_bytes())
    candidate = discover_candidate("Codici", "V", "042U0262.xml", payload, report)
    assert candidate is not None
    assert candidate.metadata.codice_redazionale == "042U0262"

    report = ConversionReport()
    payload = base64.b64encode((FIXTURES / "codice_civile_attuazione.xml").read_bytes())
    candidate = discover_candidate("Codici", "V", "042U0318.xml", payload, report)
    assert candidate is not None
    assert candidate.metadata.codice_redazionale == "042U0318"

    report = ConversionReport()
    payload = base64.b64encode(b"<root><p>arbitrary XML</p></root>")
    assert discover_candidate("Codici", "V", "arbitrary.xml", payload, report) is None
    assert report.errors[0].message == "XML root is not Akoma Ntoso"

    report = ConversionReport()
    payload = base64.b64encode(
        f'<akomaNtoso xmlns="{AKN_NS}"><act><body/></act></akomaNtoso>'.encode()
    )
    assert discover_candidate("Codici", "V", "missing-metadata.xml", payload, report) is None
    assert report.errors[0].message == "missing URN"

    report = ConversionReport()
    assert discover_candidate("Regi decreti", "V", "truncated.xml", b"<" * 1048576, report) is None
    assert report.errors[0].message == "source payload is exactly 1 MiB and appears truncated"


def test_code_collision_keeps_both_urns_at_stable_paths(tmp_path: Path) -> None:
    report = ConversionReport()
    source = (FIXTURES / "codice_civile.xml").read_bytes()
    first = discover_candidate(
        "A", "V", "first.xml", source, report
    )
    assert first is not None and first.metadata.urn
    second_urn = b"urn:nir:stato:legge:2000;1"
    second = discover_candidate(
        "A", "V", "second.xml", source.replace(first.metadata.urn.encode(), second_urn), report
    )
    assert second is not None
    chosen = select_canonical([first, second], report)
    assert {candidate.metadata.urn for candidate in chosen} == {
        first.metadata.urn, second.metadata.urn,
    }
    assert len({candidate.repo_path for candidate in chosen}) == 2
    assert all(candidate.repo_path.startswith("atti/042U0262-") for candidate in chosen)
    assert report.errors == []
    render_candidates(chosen, tmp_path, report)
    index = write_indexes(tmp_path, chosen, report, 1, 1)
    build_sqlite(tmp_path, tmp_path / "corpus.sqlite")
    assert index["counts"]["acts"] == 2
    urn_index = json.loads((tmp_path / "urn-index.json").read_text())
    assert len(urn_index["by_codice_redazionale"]["042U0262"]) == 2


def test_quality_gate_is_fail_closed() -> None:
    report = ConversionReport(xml_received=2, converted=1, skipped=1, urns=1, editorial_codes=1)
    with pytest.raises(QualityGateError):
        validate_report(report)


def test_quality_gate_requires_exact_aggregate_exception_count(tmp_path: Path) -> None:
    exceptions = tmp_path / "exceptions.json"
    exceptions.write_text(json.dumps([{
        "metric": "invalid_xml",
        "collection": "Regi decreti",
        "expected_value": 2,
        "message": "appears truncated",
        "reason": "upstream defect",
        "expires": "2999-01-01",
    }]))
    report = ConversionReport(xml_received=3, converted=1, skipped=2, urns=1, editorial_codes=1)
    for source in ("one.xml", "two.xml"):
        report.errors.append(ConversionError(
            source, "source payload appears truncated", "Regi decreti", "invalid_xml"
        ))
    validate_report(report, exceptions_path=exceptions)
    report.errors.pop()
    report.skipped = 1
    with pytest.raises(QualityGateError):
        validate_report(report, exceptions_path=exceptions)


def test_total_regression_exception_needs_exact_new_value(tmp_path: Path) -> None:
    """Normattiva sostitui' ORIGINALE con VIGENZA per sei collezioni a novembre 2026:
    i testi di vigenza contengono meno riferimenti dei testi originali, quindi la
    transizione una-tantum passa solo con l'eccezione a valore esatto; ogni altro
    valore resta fail-closed."""
    previous = {"counts": {
        "acts": 191049, "articles": 938354,
        "internal_links": 949778, "external_links": 281691,
    }}

    def report(internal: int) -> ConversionReport:
        return ConversionReport(
            xml_received=2, converted=191049, urns=191049, editorial_codes=191049,
            articles=940000, internal_links=internal, external_links=200000,
        )

    exceptions = tmp_path / "exceptions.json"
    exceptions.write_text(json.dumps([{
        "metric": "internal_links",
        "collection": "*",
        "expected_value": 908284,
        "reason": "Normattiva switched ORIGINALE collections to VIGENZA",
        "expires": "2999-01-01",
    }]))
    validate_report(report(908284), previous, exceptions_path=exceptions)
    with pytest.raises(QualityGateError, match="internal_links regressed from 949778"):
        validate_report(report(908283), previous, exceptions_path=exceptions)
    with pytest.raises(QualityGateError, match="internal_links regressed from 949778"):
        validate_report(report(908284), previous)


def test_total_regression_exception_expires(tmp_path: Path) -> None:
    previous = {"counts": {"acts": 2, "articles": 10, "internal_links": 100, "external_links": 10}}
    report = ConversionReport(
        xml_received=2, converted=2, urns=2, editorial_codes=2, articles=10,
        internal_links=90, external_links=10,
    )
    exceptions = tmp_path / "exceptions.json"
    exceptions.write_text(json.dumps([{
        "metric": "internal_links",
        "collection": "*",
        "expected_value": 90,
        "reason": "one-time source format transition",
        "expires": "2000-01-01",
    }]))
    with pytest.raises(QualityGateError, match="internal_links regressed from 100 to 90"):
        validate_report(report, previous, exceptions_path=exceptions)


def test_repo_quality_exceptions_schema_and_internal_links_abrogation_exception(
    tmp_path: Path,
) -> None:
    from italia_corpus.snapshot import _allowed_regressions

    repo_exceptions = Path(__file__).parents[1] / "quality-exceptions.json"
    assert isinstance(_allowed_regressions(repo_exceptions), list)

    previous = {"counts": {
        "acts": 204778, "articles": 1097023,
        "internal_links": 1386347, "external_links": 43008,
    }}

    def report(internal: int) -> ConversionReport:
        return ConversionReport(
            xml_received=204779, converted=204779, urns=204779, editorial_codes=204779,
            articles=1097031, internal_links=internal, external_links=43005,
        )

    exceptions = tmp_path / "exceptions.json"
    exceptions.write_text(json.dumps([{
        "metric": "internal_links",
        "collection": "*",
        "expected_value": 1386090,
        "reason": "audited upstream abrogation of 005G0244 and partial abrogation of 17G00103",
        "expires": "2999-01-01",
    }]))
    validate_report(report(1386090), previous, exceptions_path=exceptions)
    with pytest.raises(QualityGateError, match="internal_links regressed from 1386347 to 1386089"):
        validate_report(report(1386089), previous, exceptions_path=exceptions)
    with pytest.raises(QualityGateError, match="internal_links regressed from 1386347 to 1386091"):
        validate_report(report(1386091), previous, exceptions_path=exceptions)
    with pytest.raises(QualityGateError, match="internal_links regressed from 1386347 to 1386090"):
        validate_report(report(1386090), previous)


def test_vigenza_render_loses_no_source_reference(tmp_path: Path) -> None:
    """Il calo dei link interni dipende solo dalla fonte (la VIGENZA contiene meno
    <ref> dell'ORIGINALE): il renderer non deve mai perdere un ref di nessuna delle
    due forme. Ogni <ref> con href diventa esattamente un link markdown."""
    origin = (
        '<akomaNtoso xmlns="http://docs.oasis-open.org/legaldocml/ns/akn/3.0">'
        '<act name="monovigente"><meta><identification source="#src">'
        '<FRBRWork><FRBRthis value="/akn/it/act/legge/stato/2012-12-24/228/!main"/>'
        '<FRBRalias name="urn:nir" value="urn:nir:stato:legge:2012-12-24;228"/></FRBRWork>'
        '<FRBRExpression><FRBRdate date="2012-12-29"/></FRBRExpression>'
        "</identification></meta><mainBody><article eId=\"art_1\"><num>Art. 1.</num>"
        "<paragraph><content><p>Riferimento all'"
        '<ref eId="r1" href="/akn/it/act/legge/stato/2009-12-31/196/!main#art_11">legge 196/2009</ref>'
        " e all'<ref eId=\"r2\" href=\"/akn/it/act/legge/stato/1989-03-09/88/!main\">legge 88/1989</ref>"
        ".</p></content></paragraph></article></mainBody></act></akomaNtoso>"
    )
    vigenza = (
        '<akomaNtoso xmlns="http://docs.oasis-open.org/legaldocml/ns/akn/3.0">'
        '<act name="monovigente"><meta><identification source="#src">'
        '<FRBRWork><FRBRthis value="/akn/it/act/legge/stato/2012-12-24/228/!main"/>'
        '<FRBRalias name="urn:nir" value="urn:nir:stato:legge:2012-12-24;228"/></FRBRWork>'
        '<FRBRExpression><FRBRdate date="2026-02-19"/></FRBRExpression>'
        "</identification></meta><mainBody><article eId=\"art_1\"><num>Art. 1.</num>"
        "<paragraph><content><p>Disposizione vigente con solo l'"
        '<ref eId="r1" href="/akn/it/act/legge/stato/2009-12-31/196/!main#art_11">legge 196/2009</ref>'
        ".</p></content></paragraph></article></mainBody></act></akomaNtoso>"
    )
    index = {
        "urn:nir:stato:legge:2009-12-31;196": "atti/009G0201.md",
        "urn:nir:stato:legge:1989-03-09;88": "atti/089G0088.md",
    }
    for xml in (origin, vigenza):
        _, _, stats = akn_xml_to_markdown(xml, index, "atti/012G0252.md")
        total = stats.internal_links + stats.external_links + stats.unresolved_links
        assert total == xml.count("<ref ")
    _, _, stats = akn_xml_to_markdown(origin, index, "atti/012G0252.md")
    assert (stats.internal_links, stats.external_links) == (2, 0)
    _, _, stats = akn_xml_to_markdown(vigenza, index, "atti/012G0252.md")
    assert (stats.internal_links, stats.external_links) == (1, 0)


def _stale_vigenza_history(tmp_path: Path) -> dict:
    """Verified history whose Codici VIGENZA export still carries the first wording.

    The multiversion member (2020-01-01, "Ultimo testo") is the newest verified
    version and the dated direct export confirms it, while the collection's
    VIGENZA member still holds the publication text: the exact shape that made
    the snapshot gate reject atti/088G0492.md.
    """
    from test_history import archives, CUTOFF
    from test_history_sync import inputs, rewrite
    from italia_corpus import history_sync as sync

    archives(tmp_path)
    stale = tmp_path / "sources/Codici-V.zip"
    member = "1990-08-18_090A0002_VIGENZA_2025-01-01_V0.xml"
    rewrite(stale, lambda name, xml: (
        xml.replace(b"Ultimo testo", b"Testo iniziale") if name == member else xml
    ))
    with zipfile.ZipFile(tmp_path / "sources/Codici-M.zip") as archive:
        authoritative = archive.read("1990-08-18_090A0002_VIGENZA_2020-02-01_V5.xml")
    for day in ("2020-02-01", str(CUTOFF)):
        (tmp_path / f"sources/090A0002-{day}.xml").write_bytes(authoritative)
    files = inputs(tmp_path)
    report = sync.sync_history(tmp_path, CUTOFF, archives=files)
    assert report["collections"]["Codici"]["acts"]["090A0002"]["resolution"]["selected"] == "M"
    probe = {"etag": "edition", "length": (tmp_path / "sources/Codici-M.zip").stat().st_size}
    token = hashlib.sha256(json.dumps(probe, sort_keys=True).encode()).hexdigest()
    layout = tmp_path / "archives" / token
    layout.mkdir(parents=True)
    shutil.copy(tmp_path / "sources/Codici-M.zip", layout / "Codici-M.zip")
    report["fingerprints"] = {"Codici-M": probe}
    return report


def _vigenza_candidates(snapshot: Path, source: Path) -> list:
    from test_history_sync import inputs

    files = inputs(source)
    candidates = []
    with zipfile.ZipFile(files["Codici"]["V"]) as archive:
        for name in archive.namelist():
            candidate = discover_candidate("Codici", "V", name, archive.read(name), report_dummy())
            assert candidate
            candidates.append(candidate)
    return candidates


def report_dummy() -> ConversionReport:
    return ConversionReport()


def test_reconciliation_publishes_verified_text_and_passes_gate(tmp_path: Path) -> None:
    from italia_corpus.law_history import snapshot_revisions

    history_report = _stale_vigenza_history(tmp_path)
    snapshot = tmp_path / "snapshot"
    report = ConversionReport()
    canonical = select_canonical(_vigenza_candidates(snapshot, tmp_path), report)
    previous = {"coverage_date": "2025-06-01", "files": {c.repo_path: "previous" for c in canonical}}
    urn_index = pipeline.render_candidates(canonical, snapshot, report, None)
    stale = (snapshot / "atti/090A0002.md").read_text()
    assert "Testo iniziale" in stale and "Ultimo testo" not in stale

    pipeline.reconcile_verified_history(
        canonical, snapshot, report, urn_index, tmp_path, history_report, previous, None
    )

    reconciled = (snapshot / "atti/090A0002.md").read_text()
    assert "Ultimo testo" in reconciled and "Testo iniziale" not in reconciled.partition("---\n")[2]
    assert "Ultimo testo" in (snapshot / "atti/060A0001.md").read_text()
    assert report.converted == 2 and report.urns == 2 and report.editorial_codes == 2
    assert report.hashes["atti/090A0002.md"] == hashlib.sha256(
        (snapshot / "atti/090A0002.md").read_bytes()
    ).hexdigest()
    # the verified-history gate accepts the reconciled snapshot and records the
    # verified revision between the stale published text and the verified text
    baseline = tmp_path / "baseline/atti"
    baseline.mkdir(parents=True)
    (baseline / "090A0002.md").write_text(stale)
    (baseline / "060A0001.md").write_text((snapshot / "atti/060A0001.md").read_text())
    manifest = {"coverage_date": "2026-01-01", "files": dict(report.hashes)}
    revisions = snapshot_revisions(
        canonical, {}, tmp_path / "baseline", snapshot, previous, manifest,
        lambda *_: pytest.fail("unexpected fetch"), history_root=tmp_path,
    )
    assert [(r.path, r.event, r.stamp) for r in revisions] == [
        ("atti/090A0002.md", "versione", "2020-01-01")
    ]


def test_reconciliation_catches_stale_text_without_file_change(tmp_path: Path) -> None:
    history_report = _stale_vigenza_history(tmp_path)
    snapshot = tmp_path / "snapshot"
    report = ConversionReport()
    canonical = select_canonical(_vigenza_candidates(snapshot, tmp_path), report)
    urn_index = pipeline.render_candidates(canonical, snapshot, report, None)
    # the stale render is byte-identical to the previous publish, but a verified
    # event is newer than the previous coverage date: it must still reconcile
    previous = {
        "coverage_date": "1991-01-01",
        "files": {c.repo_path: report.hashes[c.repo_path] for c in canonical},
    }
    pipeline.reconcile_verified_history(
        canonical, snapshot, report, urn_index, tmp_path, history_report, previous, None
    )
    assert "Ultimo testo" in (snapshot / "atti/090A0002.md").read_text()


def test_reconciliation_fails_closed_on_corrupted_verified_version(tmp_path: Path) -> None:
    history_report = _stale_vigenza_history(tmp_path)
    snapshot = tmp_path / "snapshot"
    report = ConversionReport()
    canonical = select_canonical(_vigenza_candidates(snapshot, tmp_path), report)
    urn_index = pipeline.render_candidates(canonical, snapshot, report, None)
    previous = {"coverage_date": "2025-06-01", "files": {c.repo_path: "previous" for c in canonical}}
    with sqlite3.connect(tmp_path / "history.sqlite") as db:
        blob = zlib.compress(b"corrupted", 1)
        db.execute(
            "UPDATE versions SET markdown=? WHERE archive='Codici-M' AND urn=? AND day='2020-01-01'",
            (blob, "urn:nir:stato:legge:1990-08-07;241"),
        )
    with pytest.raises(QualityGateError, match="corrupted verified version"):
        pipeline.reconcile_verified_history(
            canonical, snapshot, report, urn_index, tmp_path, history_report, previous, None
        )


def test_reconciliation_fails_closed_on_missing_verified_source(tmp_path: Path) -> None:
    history_report = _stale_vigenza_history(tmp_path)
    snapshot = tmp_path / "snapshot"
    report = ConversionReport()
    canonical = select_canonical(_vigenza_candidates(snapshot, tmp_path), report)
    urn_index = pipeline.render_candidates(canonical, snapshot, report, None)
    previous = {"coverage_date": "2025-06-01", "files": {c.repo_path: "previous" for c in canonical}}
    for archive in (tmp_path / "archives").rglob("Codici-M.zip"):
        archive.unlink()
    with pytest.raises(QualityGateError, match="missing verified archive"):
        pipeline.reconcile_verified_history(
            canonical, snapshot, report, urn_index, tmp_path, history_report, previous, None
        )


def test_reconciliation_fails_closed_when_source_words_differ(tmp_path: Path) -> None:
    history_report = _stale_vigenza_history(tmp_path)
    snapshot = tmp_path / "snapshot"
    report = ConversionReport()
    canonical = select_canonical(_vigenza_candidates(snapshot, tmp_path), report)
    urn_index = pipeline.render_candidates(canonical, snapshot, report, None)
    previous = {"coverage_date": "2025-06-01", "files": {c.repo_path: "previous" for c in canonical}}
    from test_history_sync import rewrite

    for archive in (tmp_path / "archives").rglob("Codici-M.zip"):
        rewrite(archive, lambda _, xml: xml.replace(b"Ultimo testo", b"Parole alterate"))
    with pytest.raises(QualityGateError, match="does not reproduce the verified text"):
        pipeline.reconcile_verified_history(
            canonical, snapshot, report, urn_index, tmp_path, history_report, previous, None
        )


def _direct_verified_history(
    tmp_path: Path,
) -> tuple[dict, Path, ConversionReport, list, dict, bytes]:
    """Verified history whose newest 090A0002 event is a dated direct export.

    Mirrors the rows review_penal writes: the member names the dated export,
    source_sha256 pins the exact XML bytes and the verified markdown renders
    them. The snapshot still carries the stale VIGENZA wording.
    """
    history_report = _stale_vigenza_history(tmp_path)
    with zipfile.ZipFile(tmp_path / "sources/Codici-M.zip") as archive:
        xml_bytes = archive.read("1990-08-18_090A0002_VIGENZA_2020-02-01_V5.xml")
    snapshot = tmp_path / "snapshot"
    report = ConversionReport()
    canonical = select_canonical(_vigenza_candidates(snapshot, tmp_path), report)
    urn_index = pipeline.render_candidates(canonical, snapshot, report, None)
    _, rendered, stats = akn_xml_to_markdown(
        xml_bytes.decode("utf-8"), urn_index, "atti/090A0002.md"
    )
    body = rendered.partition("\n---\n")[2]
    with sqlite3.connect(tmp_path / "history.sqlite") as db:
        db.execute(
            "INSERT INTO versions(archive,member,code,urn,day,event,articles,source_sha256,"
            "body_sha256,markdown_sha256,markdown,publication) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                "direct", "090A0002-2020-02-01.xml", "090A0002",
                "urn:nir:stato:legge:1990-08-07;241", "2020-02-01", "versione", stats.articles,
                hashlib.sha256(xml_bytes).hexdigest(), hashlib.sha256(body.encode()).hexdigest(),
                hashlib.sha256(rendered.encode()).hexdigest(), zlib.compress(rendered.encode(), 1),
                "",
            ),
        )
    state = json.loads((tmp_path / "state.json").read_text())
    state["events"]["090A0002/2020-02-01/versione"] = [
        "urn:nir:stato:legge:1990-08-07;241",
        hashlib.sha256(body.encode()).hexdigest(),
        hashlib.sha256(rendered.encode()).hexdigest(),
    ]
    (tmp_path / "state.json").write_text(json.dumps(state))
    return history_report, snapshot, report, canonical, urn_index, xml_bytes


def _direct_reconciliation_previous(canonical: list) -> dict:
    return {"coverage_date": "2025-06-01", "files": {c.repo_path: "previous" for c in canonical}}


def test_reconciliation_reads_direct_source_from_collection_subdir(tmp_path: Path) -> None:
    history_report, snapshot, report, canonical, urn_index, _ = _direct_verified_history(tmp_path)
    edition = hashlib.sha256(
        json.dumps(history_report["sources"], sort_keys=True).encode()
    ).hexdigest()
    # Collections outside Codici file their exports in a key subdirectory of the
    # edition: the only copy of this verified source.
    subdir = tmp_path / "sources" / edition / hashlib.sha256(b"Regi decreti").hexdigest()
    subdir.mkdir(parents=True)
    (tmp_path / "sources/090A0002-2020-02-01.xml").rename(subdir / "090A0002-2020-02-01.xml")
    pipeline.reconcile_verified_history(
        canonical, snapshot, report, urn_index, tmp_path, history_report,
        _direct_reconciliation_previous(canonical), None,
    )
    assert "Ultimo testo" in (snapshot / "atti/090A0002.md").read_text().partition("---\n")[2]


def test_reconciliation_reads_direct_source_from_prior_edition(tmp_path: Path) -> None:
    history_report, snapshot, report, canonical, urn_index, _ = _direct_verified_history(tmp_path)
    # A cached plan keeps its exports in the edition that fetched them: hash the
    # sources map as it was before one archive moved on.
    prior = hashlib.sha256(json.dumps(
        {k: v for k, v in history_report["sources"].items() if k != "Codici-M"}, sort_keys=True
    ).encode()).hexdigest()
    (tmp_path / "sources" / prior).mkdir()
    (tmp_path / "sources/090A0002-2020-02-01.xml").rename(
        tmp_path / "sources" / prior / "090A0002-2020-02-01.xml"
    )
    pipeline.reconcile_verified_history(
        canonical, snapshot, report, urn_index, tmp_path, history_report,
        _direct_reconciliation_previous(canonical), None,
    )
    assert "Ultimo testo" in (snapshot / "atti/090A0002.md").read_text().partition("---\n")[2]


def test_reconciliation_fails_closed_on_unverified_direct_bytes(tmp_path: Path) -> None:
    history_report, snapshot, report, canonical, urn_index, _ = _direct_verified_history(tmp_path)
    (tmp_path / "sources/090A0002-2020-02-01.xml").write_bytes(
        b"<akomaNtoso>testo non verificato</akomaNtoso>"
    )
    with pytest.raises(
        QualityGateError, match="missing verified source direct/090A0002-2020-02-01.xml"
    ):
        pipeline.reconcile_verified_history(
            canonical, snapshot, report, urn_index, tmp_path, history_report,
            _direct_reconciliation_previous(canonical), None,
        )
    assert "Testo iniziale" in (snapshot / "atti/090A0002.md").read_text()


def test_reconciliation_restores_recovered_archive_member(tmp_path: Path) -> None:
    history_report = _stale_vigenza_history(tmp_path)
    snapshot = tmp_path / "snapshot"
    report = ConversionReport()
    canonical = select_canonical(_vigenza_candidates(snapshot, tmp_path), report)
    urn_index = pipeline.render_candidates(canonical, snapshot, report, None)
    fingerprint = history_report["fingerprints"]["Codici-M"]
    token = hashlib.sha256(json.dumps(fingerprint, sort_keys=True).encode()).hexdigest()
    archive = tmp_path / "archives" / token / "Codici-M.zip"
    with zipfile.ZipFile(archive) as source:
        originals = {
            name: source.read(name)
            for name in source.namelist() if name.endswith("VIGENZA_2020-01-01_V4.xml")
        }
    from test_history_sync import rewrite

    rewrite(archive, lambda _, xml: xml.replace(b"Ultimo testo", b"Parole alterate"))
    # A member recovered from an upstream truncation carries the SHA-256 of the
    # recovered bytes, not of the truncated ZIP entry: the recovery file backs it.
    recovery = tmp_path / "recovery"
    recovery.mkdir()
    for name, raw in originals.items():
        digest = hashlib.sha256(f"Codici-M:{name}".encode()).hexdigest()
        (recovery / f"{digest}.xml").write_bytes(raw)
    pipeline.reconcile_verified_history(
        canonical, snapshot, report, urn_index, tmp_path, history_report,
        _direct_reconciliation_previous(canonical), None,
    )
    assert "Ultimo testo" in (snapshot / "atti/090A0002.md").read_text().partition("---\n")[2]


def test_reconciliation_keeps_render_cache_converged(tmp_path: Path) -> None:
    history_report = _stale_vigenza_history(tmp_path)
    snapshot = tmp_path / "snapshot"
    report = ConversionReport()
    canonical = select_canonical(_vigenza_candidates(snapshot, tmp_path), report)
    cache_path = tmp_path / "render-cache.sqlite"
    urn_index = pipeline.render_candidates(canonical, snapshot, report, None, render_cache_path=cache_path)
    previous = {"coverage_date": "2025-06-01", "files": {c.repo_path: "previous" for c in canonical}}
    pipeline.reconcile_verified_history(
        canonical, snapshot, report, urn_index, tmp_path, history_report, previous, cache_path
    )
    verified_digest = report.hashes["atti/090A0002.md"]
    # the next run rediscovers the same VIGENZA member and must reuse the
    # verified text instead of re-rendering the stale wording
    next_report = ConversionReport()
    next_canonical = select_canonical(_vigenza_candidates(snapshot, tmp_path), next_report)
    pipeline.render_candidates(
        next_canonical, snapshot, next_report, None,
        reuse_source=snapshot, render_cache_path=cache_path,
    )
    assert next_report.hashes["atti/090A0002.md"] == verified_digest
    assert "Ultimo testo" in (snapshot / "atti/090A0002.md").read_text()


def test_manifest_and_sqlite(tmp_path: Path) -> None:
    report = ConversionReport()
    candidates = select_canonical(discover_candidates([("codes", "V", FIXTURES)], report), report)
    render_candidates(candidates, tmp_path, report)
    manifest = write_indexes(tmp_path, candidates, report, 1, 1)
    validate_report(report)
    database = tmp_path / "corpus.sqlite"
    build_sqlite(tmp_path, database)
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT count(*) FROM documents").fetchone()[0] == len(candidates)
        assert db.execute("SELECT count(*) FROM articles").fetchone()[0] == report.articles
    assert manifest["counts"]["acts"] == len(candidates)
    index = json.loads((tmp_path / "urn-index.json").read_text())
    assert index["schema_version"] == SCHEMA_VERSION
    assert index["by_codice_redazionale"]["030U1398"][0]["urn"].endswith(";1398")
    assert manifest["by_collection"]["codes"]["converted"] == len(candidates)
    assert cli_main(["get", "--urn", "urn:nir:stato:regio.decreto:1930-10-19;1398", "--database", str(database)]) == 0
    assert cli_main(["search", "omicidio", "--database", str(database)]) == 0
    assert cli_main([
        "get", "--urn", "urn:nir:stato:legge:2020-01-01;9", "--article", "art-1",
        "--vigente-al", "2021-01-01", "--database", str(database),
    ]) == 0


def test_multi_collection_snapshot_integration(tmp_path: Path) -> None:
    report = ConversionReport()
    civil = discover_candidate(
        "Codici", "V", "civil.xml", (FIXTURES / "codice_civile.xml").read_bytes(), report
    )
    penal = discover_candidate(
        "Leggi", "V", "penal.xml", (FIXTURES / "codice_penale.xml").read_bytes(), report
    )
    assert civil is not None and penal is not None
    candidates = select_canonical([civil, penal], report)
    render_candidates(candidates, tmp_path, report)
    manifest = write_indexes(tmp_path, candidates, report, 2, 2)
    build_sqlite(tmp_path, tmp_path / "corpus.sqlite")
    assert manifest["collections"] == {"requested": 2, "downloaded": 2}
    assert set(manifest["by_collection"]) == {"Codici", "Leggi"}
    assert manifest["counts"]["acts"] == 2
    with sqlite3.connect(tmp_path / "corpus.sqlite") as db:
        assert db.execute("SELECT count(*) FROM documents").fetchone()[0] == 2


def test_legacy_archive_precedes_atomic_staging(tmp_path: Path) -> None:
    repository = tmp_path / "repository"
    remote = tmp_path / "remote.git"
    subprocess.run(["git", "init", "--bare", str(remote)], check=True, capture_output=True)
    repository.mkdir()
    subprocess.run(["git", "init", "-b", "main"], cwd=repository, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.name", "Test"], cwd=repository, check=True)
    subprocess.run(["git", "config", "user.email", "test@example.com"], cwd=repository, check=True)
    subprocess.run(["git", "remote", "add", "origin", str(remote)], cwd=repository, check=True)
    legacy = repository / "Codici"
    legacy.mkdir()
    (legacy / "old.md").write_text("legacy\n")
    subprocess.run(["git", "add", "."], cwd=repository, check=True)
    subprocess.run(["git", "commit", "-m", "legacy"], cwd=repository, check=True, capture_output=True)

    snapshot = tmp_path / "snapshot"
    (snapshot / "atti").mkdir(parents=True)
    (snapshot / "atti" / "new.md").write_text("new\n")
    artifacts = tmp_path / "artifacts"
    artifacts.mkdir()
    (artifacts / "SHA256SUMS").write_text("")
    archive = build_legacy_archive(repository, ["Codici"], artifacts)
    assert archive is not None and archive.stat().st_size > 0
    assert archive.name in (artifacts / "SHA256SUMS").read_text()

    staged = stage_snapshot(snapshot, repository, ["Codici"])
    assert staged is not None
    tag, _ = staged
    push_snapshot(repository, "main", tag)
    assert not legacy.exists()
    assert (repository / "atti" / "new.md").is_file()
    refs = subprocess.run(
        ["git", "show-ref"], cwd=remote, check=True, capture_output=True, text=True
    ).stdout
    assert "refs/heads/main" in refs and f"refs/tags/{tag}" in refs


def test_issue_coverage_gate_distinguishes_missing_source(tmp_path: Path) -> None:
    requirements = tmp_path / "coverage.json"
    requirements.write_text(json.dumps({
        "required": [{"codice_redazionale": "030U1398", "min_articles": 100}],
        "known_gaps": [{"description": "D.M. 17 gennaio 2018 absent upstream"}],
    }))
    report = ConversionReport(document_articles={"atti/030U1398.md": 2})
    with pytest.raises(QualityGateError, match="expected at least 100"):
        validate_required_coverage(report, requirements)


def test_dry_run_cli_does_not_initialize_github(tmp_path: Path, monkeypatch) -> None:
    calls = []
    monkeypatch.setattr(sys, "argv", ["italia-corpus-pipeline", "--dry-run", str(tmp_path)])
    monkeypatch.setattr(pipeline_cli, "github_client", lambda: pytest.fail("GitHub initialized"))
    monkeypatch.setattr(
        pipeline_cli,
        "publish_normattiva_snapshot",
        lambda root, gh, **options: calls.append((root, gh, options)) or tmp_path,
    )
    pipeline_cli.main()
    assert calls == [(
        str(tmp_path), None,
        {"dry_run": True, "baseline": None, "smoke_test": False, "download_cache": None},
    )]


def test_smoke_test_cli_requires_dry_run(monkeypatch) -> None:
    monkeypatch.setattr(sys, "argv", ["italia-corpus-pipeline", "--smoke-test", "/tmp"])
    with pytest.raises(SystemExit, match="2"):
        pipeline_cli.main()


def test_download_is_fail_closed_on_empty_archives(tmp_path: Path, monkeypatch) -> None:
    class EmptyResponse:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return None

        def raise_for_status(self) -> None:
            return None

        def iter_content(self, size: int):
            return iter(())

    monkeypatch.setattr(pipeline, "DOWNLOAD_MAX_ATTEMPTS", 1)
    monkeypatch.setattr(pipeline.requests, "get", lambda *args, **kwargs: EmptyResponse())
    with pytest.raises(RuntimeError, match="Collezione vuota.*empty download"):
        pipeline._download({"nome": "Collezione vuota"}, tmp_path / "empty.zip")


def test_download_reuses_only_a_valid_zip_cache(tmp_path: Path, monkeypatch, caplog) -> None:
    payload = io.BytesIO()
    with zipfile.ZipFile(payload, "w") as archive:
        archive.writestr("act.xml", "<xml/>")
    archive_bytes = payload.getvalue()

    class ZipResponse:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return None

        def raise_for_status(self) -> None:
            return None

        def iter_content(self, size: int):
            return iter((archive_bytes,))

    cache = tmp_path / "cache.zip"
    caplog.set_level(logging.INFO, logger="italia_corpus")
    monkeypatch.setattr(pipeline.requests, "get", lambda *args, **kwargs: ZipResponse())
    destination = tmp_path / "download.zip"
    assert pipeline._download(
        {"nome": "Cached", "formatoRichiesta": "V"}, destination, cache
    ) is False
    assert cache.with_suffix(".zip.sha256").is_file()
    inventory = json.loads((tmp_path / "inventory.json").read_text())
    assert inventory["archives"]["cache.zip"]["members"] == 1

    monkeypatch.setattr(
        pipeline.requests,
        "get",
        lambda *args, **kwargs: pytest.fail("valid cache should avoid the network"),
    )
    destination.unlink()
    assert pipeline._download(
        {"nome": "Cached", "formatoRichiesta": "V"}, destination, cache
    ) is True
    assert destination.read_bytes() == cache.read_bytes()
    assert "format=V cache_hit=false" in caplog.text
    assert "format=V cache_hit=true" in caplog.text


def test_discovery_cache_stores_references_without_xml_bodies(tmp_path: Path) -> None:
    report = ConversionReport()
    candidate = discover_candidate(
        "Codici", "V", "cached.xml", (FIXTURES / "codice_civile.xml").read_bytes(), report
    )
    assert candidate is not None
    candidate = replace(
        candidate,
        content=None,
        archive_name="codici-V-2026-08-28.zip",
        member_name="cached.xml",
    )
    cache = pipeline._discovery_cache_path(tmp_path, {
        "nomeCollezione": "Codici", "formatoCollezione": "V", "dataCreazione": "2026-08-28",
    })
    pipeline._cache_discovery(cache, pipeline._DiscoveryCheckpoint([candidate], report, "a" * 64, "V"))

    restored = pipeline._restore_discovery(cache)

    assert restored is not None
    assert restored.candidates == [candidate]
    assert restored.report.xml_received == 1
    assert restored.report.collections == {"Codici": {"xml_received": 1}}
    with gzip.open(cache, "rt", encoding="utf-8") as stream:
        payload = json.load(stream)
    assert payload["archive_sha256"] == "a" * 64
    assert payload["source_format"] == "V"
    assert "content" not in payload["candidates"][0]


def test_renderer_reads_a_candidate_from_its_cached_zip(tmp_path: Path) -> None:
    report = ConversionReport()
    candidate = discover_candidate(
        "Codici", "V", "cached.xml", (FIXTURES / "codice_civile.xml").read_bytes(), report
    )
    assert candidate is not None
    archive_name = "codici-V-2026-08-28.zip"
    candidate = replace(
        candidate, content=None, archive_name=archive_name, member_name="cached.xml"
    )
    with zipfile.ZipFile(tmp_path / archive_name, "w") as archive:
        archive.writestr("cached.xml", (FIXTURES / "codice_civile.xml").read_bytes())

    render_candidates([candidate], tmp_path / "snapshot", report, tmp_path)

    assert (tmp_path / "snapshot" / candidate.repo_path).is_file()
    assert report.errors == []


@pytest.fixture
def collection_download(tmp_path: Path, monkeypatch):
    collection = {
        "nomeCollezione": "Codici", "formatoCollezione": "V",
        "formatiDisponibili": ["O", "V"], "dataCreazione": "2026-08-28",
    }
    names = ("codice_civile.xml", "codice_penale.xml")
    payload = io.BytesIO()
    with zipfile.ZipFile(payload, "w") as archive:
        for name in names:
            archive.writestr(name, (FIXTURES / name).read_bytes())
    calls = []
    unavailable = set()

    class Response:
        status_code = 200
        headers = {}

        def __enter__(self):
            return self

        def __exit__(self, *args):
            pass

        def raise_for_status(self):
            pass

        def iter_content(self, size):
            yield payload.getvalue()

    def get(*args, params, **kwargs):
        calls.append(params["formatoRichiesta"])
        if calls[-1] in unavailable:
            raise pipeline.requests.ConnectionError("unavailable")
        return Response()

    monkeypatch.setattr(pipeline.requests, "get", get)
    monkeypatch.setattr(pipeline, "DOWNLOAD_MAX_ATTEMPTS", 1)
    monkeypatch.setattr(pipeline, "fetch_predefined_collections", lambda: [
        collection, dict(collection, formatoCollezione="O"),
    ])
    monkeypatch.setattr(pipeline, "fetch_missing_sources", lambda *args: [])
    monkeypatch.setattr(pipeline, "validate_required_coverage", lambda *args: [])
    monkeypatch.setattr(pipeline, "build_artifacts", lambda *args, **kwargs: [])
    monkeypatch.delenv("GAZZETTA_SERIES", raising=False)
    return collection, calls, unavailable


def test_discovery_cache_hit_restores_missing_zip_without_rediscovery(
    tmp_path: Path, monkeypatch, collection_download,
) -> None:
    collection, calls, _ = collection_download
    cache = tmp_path / "cache"
    work = tmp_path / "work"
    pipeline.publish_normattiva_snapshot(str(work), None, dry_run=True, download_cache=cache)
    archive = cache / pipeline._archive_cache_name(
        collection, pipeline.collection_download_params(collection)
    )
    archive.unlink()
    monkeypatch.setattr(
        pipeline, "ProcessPoolExecutor", lambda **kwargs: pytest.fail("rediscovered matching ZIP")
    )

    pipeline.publish_normattiva_snapshot(str(work), None, dry_run=True, download_cache=cache)

    assert calls == ["V", "V"]
    assert archive.is_file()


@pytest.mark.parametrize("changed", ["checksum", "member", "recovery", "format"])
def test_discovery_cache_requires_matching_sources(tmp_path: Path, changed: str) -> None:
    archive = tmp_path / "codici-V-2026-08-28.zip"
    report = ConversionReport()
    candidate = discover_candidate(
        "Codici", "V", "cached.xml", (FIXTURES / "codice_civile.xml").read_bytes(), report
    )
    assert candidate is not None
    recovery = tmp_path / "recovered.xml"
    recovery.write_text(candidate.content or "", encoding="utf-8")
    with zipfile.ZipFile(archive, "w") as zipped:
        zipped.writestr("cached.xml", candidate.content or "")
    digest = pipeline.sha256_file(archive)
    checkpoint = pipeline._DiscoveryCheckpoint([
        replace(candidate, content=None, archive_name=archive.name, member_name="cached.xml"),
        replace(candidate, content=None, xml_path=recovery),
    ], report, digest, "V")

    assert pipeline._restore_discovery_sources(archive, checkpoint, "V")
    if changed == "checksum":
        with zipfile.ZipFile(archive, "w") as zipped:
            zipped.writestr("cached.xml", "same member, different payload")
    elif changed == "member":
        checkpoint.candidates[0] = replace(checkpoint.candidates[0], member_name="missing.xml")
    elif changed == "recovery":
        recovery.unlink()
        recovery.mkdir()
    else:
        checkpoint.source_format = "O"
    assert not pipeline._restore_discovery_sources(archive, checkpoint, "V")


def test_smoke_test_never_writes_or_reuses_discovery_checkpoint(
    tmp_path: Path, monkeypatch, collection_download,
) -> None:
    collection, calls, _ = collection_download
    cache = tmp_path / "cache"
    work = tmp_path / "work"
    checkpoint = pipeline._discovery_cache_path(cache, collection)
    monkeypatch.setattr(pipeline, "SMOKE_XML_PER_COLLECTION", 1)

    def run(*, smoke_test):
        output = pipeline.publish_normattiva_snapshot(
            str(work), None, dry_run=True, smoke_test=smoke_test, download_cache=cache
        )
        return json.loads((output / "snapshot" / "manifest.json").read_text())["counts"]["acts"]

    assert run(smoke_test=True) == 1
    assert not checkpoint.exists()
    assert run(smoke_test=False) == 2
    original = checkpoint.read_bytes()
    assert run(smoke_test=True) == 1
    assert checkpoint.read_bytes() == original
    assert calls == ["V"]


def test_format_fallback_checkpoint_leaves_preferred_format_eligible(
    tmp_path: Path, collection_download,
) -> None:
    collection, calls, unavailable = collection_download
    unavailable.add("V")
    cache = tmp_path / "cache"
    work = tmp_path / "work"
    preferred = pipeline._discovery_cache_path(cache, collection)
    fallback = pipeline._discovery_cache_path(cache, collection, "O")
    for _ in range(2):
        pipeline.publish_normattiva_snapshot(str(work), None, dry_run=True, download_cache=cache)

    assert calls == ["V", "O", "V"]
    assert not preferred.exists()
    restored = pipeline._restore_discovery(fallback)
    assert restored is not None and restored.source_format == "O"
    unavailable.clear()
    pipeline.publish_normattiva_snapshot(str(work), None, dry_run=True, download_cache=cache)

    assert calls == ["V", "O", "V", "V"]
    restored = pipeline._restore_discovery(preferred)
    assert restored is not None and restored.source_format == "V"


def test_successful_run_prunes_stale_download_cache(tmp_path: Path) -> None:
    cache = tmp_path / "cache"
    cache.mkdir()
    inventory = {
        "schema_version": 1,
        "archives": {"current.zip": {}, "stale.zip": {}},
    }
    (cache / "inventory.json").write_text(json.dumps(inventory))
    for name in ("current.zip", "stale.zip"):
        (cache / name).write_bytes(b"zip")
        (cache / f"{name}.sha256").write_text("checksum")
    (cache / "stale.zip.partial").write_bytes(b"partial")
    discovery = cache / "discovery"
    discovery.mkdir()
    (discovery / "current-v2.json.gz").write_bytes(b"current")
    (discovery / "stale-v2.json.gz").write_bytes(b"stale")

    pipeline._prune_download_cache(cache, {"current.zip"}, {"current-v2.json.gz"})

    assert (cache / "current.zip").exists()
    assert not (cache / "stale.zip").exists()
    assert not (cache / "stale.zip.sha256").exists()
    assert not (cache / "stale.zip.partial").exists()
    assert (discovery / "current-v2.json.gz").exists()
    assert not (discovery / "stale-v2.json.gz").exists()
    assert json.loads((cache / "inventory.json").read_text())["archives"] == {"current.zip": {}}


def test_upstream_check_requires_fingerprints_from_a_successful_run(
    tmp_path: Path, monkeypatch
) -> None:
    collection = {
        "nomeCollezione": "Codici", "formatoCollezione": "V", "dataCreazione": "2026-08-28",
    }
    monkeypatch.setattr(pipeline, "fetch_predefined_collections", lambda: [collection])
    monkeypatch.setattr(pipeline, "_collection_fingerprint", _fake_probe("etag-1", 123))

    assert not pipeline.upstream_collections_are_cached(tmp_path)
    checkpoint = pipeline._discovery_cache_path(tmp_path, collection)
    checkpoint.parent.mkdir(parents=True)
    checkpoint.touch()

    # senza fingerprint registrati il check resta conservativo: serve un run che li registri
    assert not pipeline.upstream_collections_are_cached(tmp_path)
    pipeline.store_upstream_fingerprints(tmp_path, [collection])
    assert pipeline.upstream_collections_are_cached(tmp_path)


def test_release_assets_split_at_github_limit(tmp_path: Path, monkeypatch) -> None:
    artifact = tmp_path / "corpus.sqlite"
    artifact.write_bytes(b"0123456789")
    sums = tmp_path / "SHA256SUMS"
    sums.write_text(f"{hashlib.sha256(artifact.read_bytes()).hexdigest()}  corpus.sqlite\n")
    monkeypatch.setattr(pipeline, "MAX_RELEASE_ASSET_BYTES", 4)

    assets = pipeline._release_assets([artifact, sums])

    assert [path.name for path in assets] == [
        "corpus.sqlite.part001", "corpus.sqlite.part002", "corpus.sqlite.part003", "SHA256SUMS",
    ]
    assert b"".join(path.read_bytes() for path in assets[:-1]) == b"0123456789"
    assert not artifact.exists()


def test_git_accepts_a_generic_http_token(tmp_path: Path, monkeypatch) -> None:
    captured = {}

    def fake_run(*args, **kwargs):
        captured.update(kwargs["env"])
        return subprocess.CompletedProcess(args[0], 0, "", "")

    monkeypatch.setattr(git_ops.subprocess, "run", fake_run)

    git_ops.git(["status"], str(tmp_path), auth_token="secret", auth_username="oauth2")

    assert captured["GIT_CONFIG_KEY_0"] == "http.extraheader"
    assert captured["GIT_CONFIG_VALUE_0"].endswith("b2F1dGgyOnNlY3JldA==")


def test_download_resumes_a_partial_response(tmp_path: Path, monkeypatch) -> None:
    payload = io.BytesIO()
    with zipfile.ZipFile(payload, "w") as archive:
        archive.writestr("act.xml", "<xml/>")
    archive_bytes = payload.getvalue()
    split = len(archive_bytes) // 2
    calls = []

    class PartialResponse:
        status_code = 200
        headers = {}

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return None

        def raise_for_status(self) -> None:
            return None

        def iter_content(self, size: int):
            yield archive_bytes[:split]
            raise pipeline.requests.ConnectionError("reset")

    class ResumedResponse(PartialResponse):
        status_code = 206
        headers = {"Content-Range": f"bytes {split}-{len(archive_bytes) - 1}/{len(archive_bytes)}"}

        def iter_content(self, size: int):
            yield archive_bytes[split:]

    def fake_get(*args, **kwargs):
        calls.append(kwargs["headers"])
        return PartialResponse() if len(calls) == 1 else ResumedResponse()

    monkeypatch.setattr(pipeline, "DOWNLOAD_MAX_ATTEMPTS", 2)
    monkeypatch.setattr(pipeline, "DOWNLOAD_RETRY_SLEEP_SEC", 0)
    monkeypatch.setattr(pipeline.requests, "get", fake_get)
    destination = tmp_path / "download.zip"
    cache = tmp_path / "cache.zip"

    assert pipeline._download(
        {"nome": "Resumable", "formatoRichiesta": "V"}, destination, cache
    ) is False
    assert calls[1]["Range"] == f"bytes={split}-"
    assert destination.read_bytes() == archive_bytes
    assert not (tmp_path / "resumable-V.zip.partial").exists()


def test_download_resumes_same_etag_across_upstream_editions(
    tmp_path: Path, monkeypatch
) -> None:
    payload = io.BytesIO()
    with zipfile.ZipFile(payload, "w") as archive:
        archive.writestr("act.xml", "<xml/>")
    archive_bytes = payload.getvalue()
    split = len(archive_bytes) // 2
    calls = []

    class Response:
        status_code = 200
        headers = {"X-ETag": "stable"}

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return None

        def raise_for_status(self) -> None:
            return None

        def iter_content(self, size: int):
            yield archive_bytes[:split]
            raise pipeline.requests.ConnectionError("reset")

    class ResumedResponse(Response):
        status_code = 206
        headers = {
            "X-ETag": "stable",
            "Content-Range": f"bytes {split}-{len(archive_bytes) - 1}/{len(archive_bytes)}",
        }

        def iter_content(self, size: int):
            yield archive_bytes[split:]

    monkeypatch.setattr(pipeline, "DOWNLOAD_MAX_ATTEMPTS", 1)
    monkeypatch.setattr(pipeline.requests, "get", lambda *args, **kwargs: (
        calls.append(kwargs["headers"]) or (Response() if len(calls) == 1 else ResumedResponse())
    ))
    params = {"nome": "Resumable", "formatoRichiesta": "V"}
    with pytest.raises(RuntimeError):
        pipeline._download(params, tmp_path / "first.zip", tmp_path / "cache-2026-07-27.zip")
    assert pipeline._download(
        params, tmp_path / "second.zip", tmp_path / "cache-2026-07-28.zip"
    ) is False
    assert calls[1]["Range"] == f"bytes={split}-"
    assert (tmp_path / "second.zip").read_bytes() == archive_bytes


def test_download_discards_cache_when_checksum_inventory_mismatches(
    tmp_path: Path, monkeypatch
) -> None:
    cache = tmp_path / "cache.zip"
    with zipfile.ZipFile(cache, "w") as archive:
        archive.writestr("act.xml", "<xml/>")
    cache.with_suffix(".zip.sha256").write_text("0" * 64 + "  cache.zip\n")
    (tmp_path / "inventory.json").write_text(json.dumps({
        "schema_version": 1,
        "archives": {"cache.zip": {"sha256": "0" * 64, "size": cache.stat().st_size,
                                           "members": 1}},
    }))
    monkeypatch.setattr(pipeline, "DOWNLOAD_MAX_ATTEMPTS", 1)
    monkeypatch.setattr(
        pipeline.requests,
        "get",
        lambda *args, **kwargs: (_ for _ in ()).throw(pipeline.requests.RequestException("offline")),
    )
    with pytest.raises(RuntimeError, match="offline"):
        pipeline._download({"nome": "Cached", "formatoRichiesta": "V"}, tmp_path / "out.zip", cache)
    assert not cache.exists()


def test_cached_zip_member_corruption_surfaces_at_read_time(tmp_path: Path, monkeypatch) -> None:
    cache = tmp_path / "cache.zip"
    with zipfile.ZipFile(cache, "w", compression=zipfile.ZIP_STORED) as archive:
        archive.writestr("act.xml", "unique member payload")
    corrupted = cache.read_bytes().replace(b"unique member payload", b"broken member payload")
    cache.write_bytes(corrupted)
    digest = hashlib.sha256(corrupted).hexdigest()
    cache.with_suffix(".zip.sha256").write_text(f"{digest}  cache.zip\n")
    (tmp_path / "inventory.json").write_text(json.dumps({
        "schema_version": 1,
        "archives": {"cache.zip": {"sha256": digest, "size": cache.stat().st_size,
                                           "members": 1}},
    }))
    monkeypatch.setattr(
        pipeline.requests,
        "get",
        lambda *args, **kwargs: (_ for _ in ()).throw(AssertionError("cache hit must not download")),
    )
    destination = tmp_path / "out.zip"
    assert pipeline._download({"nome": "Cached", "formatoRichiesta": "V"}, destination, cache) is True
    with zipfile.ZipFile(destination) as archive:
        with pytest.raises(zipfile.BadZipFile):
            archive.read("act.xml")


def test_collection_download_falls_back_to_an_advertised_format(
    tmp_path: Path, monkeypatch
) -> None:
    attempted = []

    def fake_download(params, destination, cache):
        attempted.append(params["formatoRichiesta"])
        if params["formatoRichiesta"] != "M":
            raise RuntimeError("empty")
        return False

    monkeypatch.setattr(pipeline, "_download", fake_download)
    params, cache_hit = pipeline._download_collection(
        {
            "nomeCollezione": "Intermittente",
            "formatoCollezione": "V",
            "formatiDisponibili": ["M", "O", "V"],
            "dataCreazione": "2026-07-21",
        },
        tmp_path / "archive.zip",
        tmp_path / "cache",
    )
    assert attempted == ["V", "O", "M"]
    assert params["formatoRichiesta"] == "M"
    assert cache_hit is False


def test_smoke_test_skips_collection_after_all_download_formats_fail(
    tmp_path: Path, monkeypatch, caplog
) -> None:
    monkeypatch.setattr(
        pipeline,
        "_download_collection",
        lambda *args: (_ for _ in ()).throw(RuntimeError("connection reset")),
    )
    caplog.set_level(logging.WARNING, logger="italia_corpus")

    result = pipeline._download_collection_for_run(
        {"nomeCollezione": "Intermittente"},
        tmp_path / "archive.zip",
        tmp_path / "cache",
        smoke_test=True,
    )

    assert result is None
    assert "Skipping unavailable collection during smoke test: connection reset" in caplog.text


def test_snapshot_fails_when_collection_download_fails(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr(
        pipeline,
        "_download_collection",
        lambda *args: (_ for _ in ()).throw(RuntimeError("connection reset")),
    )

    with pytest.raises(RuntimeError, match="connection reset"):
        pipeline._download_collection_for_run(
            {"nomeCollezione": "Intermittente"},
            tmp_path / "archive.zip",
            tmp_path / "cache",
            smoke_test=False,
        )


def test_parallel_render_matches_serial(tmp_path: Path, monkeypatch) -> None:
    template = (FIXTURES / "codice_penale.xml").read_text(encoding="utf-8")
    candidates = []
    for archive_name, start in (("a.zip", 100), ("b.zip", 250)):
        with zipfile.ZipFile(tmp_path / archive_name, "w") as archive:
            for number in range(start, start + 130):
                raw = template.replace(";1398", f";{number}").replace(
                    "030U1398", f"030U{number:04d}"
                )
                member = f"2026-01-01_{number:04d}A00001.xml"
                archive.writestr(member, raw)
                candidate = discover_candidate(
                    "Bench", "V", f"Bench/{member}", raw.encode(), ConversionReport()
                )
                assert candidate is not None
                candidates.append(replace(
                    candidate, content=None, archive_name=archive_name, member_name=member
                ))

    serial_report, parallel_report = ConversionReport(), ConversionReport()
    monkeypatch.setattr(converter, "RENDER_POOL_MIN_MEMBERS", 10**9)
    converter.render_candidates(candidates, tmp_path / "serial", serial_report, tmp_path)
    monkeypatch.setattr(converter, "RENDER_POOL_MIN_MEMBERS", 1)
    converter.render_candidates(candidates, tmp_path / "parallel", parallel_report, tmp_path)

    for field_name in ("converted", "skipped", "articles", "internal_links", "external_links",
                       "urns", "editorial_codes", "hashes", "document_articles"):
        assert getattr(parallel_report, field_name) == getattr(serial_report, field_name), field_name
    assert parallel_report.errors == serial_report.errors
    for serial_file in (tmp_path / "serial").rglob("*.md"):
        parallel_file = tmp_path / "parallel" / serial_file.relative_to(tmp_path / "serial")
        assert parallel_file.read_bytes() == serial_file.read_bytes()


def _prepare_upstream(tmp_path: Path, numero_atti: int) -> list[dict]:
    collections = [{
        "nomeCollezione": "Bench", "formatoCollezione": "V",
        "dataCreazione": "2026-09-08", "numeroAtti": numero_atti,
    }]
    discovery = pipeline._discovery_cache_path(tmp_path, collections[0])
    discovery.parent.mkdir(parents=True, exist_ok=True)
    discovery.touch()
    return collections


def _fake_probe(etag: str, length: int):
    def probe(collection: dict, session=None) -> dict:
        return {
            "format": "V", "numero_atti": collection.get("numeroAtti", 0),
            "etag": etag, "length": length,
        }
    return probe


def test_upstream_check_skips_when_fingerprints_match(tmp_path: Path, monkeypatch) -> None:
    collections = _prepare_upstream(tmp_path, 2921)
    monkeypatch.setattr(pipeline, "fetch_predefined_collections", lambda: collections)
    monkeypatch.setattr(pipeline, "_collection_fingerprint", _fake_probe("etag-1", 72637059))
    pipeline.store_upstream_fingerprints(tmp_path, collections)
    monkeypatch.setattr(pipeline, "_collection_fingerprint", _fake_probe("etag-1", 72637059))
    assert pipeline.upstream_collections_are_cached(tmp_path) is True


def test_upstream_check_detects_changed_package(tmp_path: Path, monkeypatch) -> None:
    collections = _prepare_upstream(tmp_path, 2921)
    monkeypatch.setattr(pipeline, "fetch_predefined_collections", lambda: collections)
    monkeypatch.setattr(pipeline, "_collection_fingerprint", _fake_probe("etag-1", 72637059))
    pipeline.store_upstream_fingerprints(tmp_path, collections)

    changed = [
        _fake_probe("etag-2", 72637059),
        _fake_probe("etag-1", 72637100),
        _fake_probe("etag-1", 72637059),
    ]
    for index, probe in enumerate(changed):
        if index == 2:
            collections[0]["numeroAtti"] = 2922
        monkeypatch.setattr(pipeline, "_collection_fingerprint", probe)
        assert pipeline.upstream_collections_are_cached(tmp_path) is False


def test_quality_gate_tolerates_external_growth_only_with_internal_growth() -> None:
    def report(external: int, internal: int) -> ConversionReport:
        return ConversionReport(
            xml_received=1, converted=1, urns=1, editorial_codes=1,
            external_links=external, internal_links=internal,
        )

    previous = {"counts": {"external_links": 1000, "internal_links": 5000}}
    validate_report(report(1004, 6000), previous)
    validate_report(report(990, 5000), previous)
    with pytest.raises(QualityGateError, match="internal_links grew by only 10"):
        validate_report(report(1050, 5010), previous)


def test_external_growth_exception_matches_exact_value_and_expires(tmp_path: Path) -> None:
    def report(external: int, internal: int) -> ConversionReport:
        return ConversionReport(
            xml_received=1, converted=1, urns=1, editorial_codes=1,
            external_links=external, internal_links=internal,
        )

    previous = {"counts": {"external_links": 228352, "internal_links": 922150}}
    exceptions = tmp_path / "exceptions.json"
    exceptions.write_text(json.dumps([{
        "metric": "external_links",
        "collection": "*",
        "expected_value": 228367,
        "reason": "audited upstream authorialNote removals offsetting new-act internal link growth",
        "expires": "2999-01-01",
    }]))
    validate_report(report(228367, 922151), previous, exceptions_path=exceptions)
    with pytest.raises(QualityGateError, match="external_links increased from 228352 to 228368"):
        validate_report(report(228368, 922151), previous, exceptions_path=exceptions)
    with pytest.raises(QualityGateError, match="external_links increased from 228352 to 228367"):
        validate_report(report(228367, 922151), previous)

    expired = tmp_path / "expired.json"
    expired.write_text(json.dumps([{
        "metric": "external_links",
        "collection": "*",
        "expected_value": 228367,
        "reason": "expired exception",
        "expires": "2000-01-01",
    }]))
    with pytest.raises(QualityGateError, match="external_links increased from 228352 to 228367"):
        validate_report(report(228367, 922151), previous, exceptions_path=expired)


def test_date_number_alias_resolves_friendly_ref_forms(tmp_path: Path) -> None:
    canonical = "urn:nir:stato:regio.decreto:1942-03-16;262"
    urn_index = {canonical: "atti/042U0262.md"}
    converter._add_date_number_aliases(urn_index)
    assert urn_index["urn:nir:alias:1942-03-16;262"] == "atti/042U0262.md"

    from italia_corpus.refs import RefContext, resolve_ref

    ctx = RefContext(urn_index=urn_index, source_repo_path="atti/030U1398.md")
    rendered, kind = resolve_ref(
        "urn:nir:stato:codice.civile:1942-03-16;262#art_1", "Codice civile", ctx, with_kind=True,
    )
    assert kind == "internal"
    assert rendered == "[Codice civile](042U0262.md#art-1)"


def test_date_number_alias_skips_ambiguous_tails(tmp_path: Path) -> None:
    urn_index = {
        "urn:nir:stato:legge:1950-05-12;1": "atti/050U0001.md",
        "urn:nir:stato:decreto:1950-05-12;1": "atti/050U0001-abc123def456.md",
    }
    converter._add_date_number_aliases(urn_index)
    assert "urn:nir:alias:1950-05-12;1" not in urn_index


def test_date_number_alias_covers_year_only_forms_when_unambiguous() -> None:
    urn_index = {"urn:nir:stato:legge:1988-08-23;400": "atti/088G0458.md"}
    converter._add_date_number_aliases(urn_index)
    assert urn_index["urn:nir:alias:1988;400"] == "atti/088G0458.md"

    ambiguous = {
        "urn:nir:stato:legge:1988-08-23;400": "atti/088G0458.md",
        "urn:nir:stato:decreto:1988-12-31;400": "atti/088U0400.md",
    }
    converter._add_date_number_aliases(ambiguous)
    assert "urn:nir:alias:1988;400" not in ambiguous


def _previous_snapshot_fixture(tmp_path: Path) -> tuple[Path, dict]:
    source_dir = tmp_path / "previous"
    (source_dir / "collections").mkdir(parents=True)
    (source_dir / "atti").mkdir()
    urns = ["urn:a", "urn:b"]
    (source_dir / "collections" / "bench.json").write_text(json.dumps(
        {"schema_version": SCHEMA_VERSION, "name": "Bench", "urns": urns}), encoding="utf-8")
    documents = {
        "urn:a": {"path": "atti/a.md", "codice_redazionale": "001A0001"},
        "urn:b": {"path": "atti/b.md", "codice_redazionale": "002B0002"},
    }
    (source_dir / "urn-index.json").write_text(json.dumps(
        {"schema_version": SCHEMA_VERSION, "documents": documents}), encoding="utf-8")
    for urn, name in (("urn:a", "a"), ("urn:b", "b")):
        (source_dir / "atti" / f"{name}.md").write_text(
            f"---\nurn: {urn}\ntipo: LEGGE\ndata: 2000-01-01\n---\n"
            '<a id="art-1" data-akn-name="article"></a>\n## Art. 1.\n'
            "[rif](042U0262.md#art-1) e [fuori](https://www.normattiva.it/uri-res/N2Ls?urn:x)\n",
            encoding="utf-8",
        )
    previous = {
        "by_collection": {"Bench": {"converted": 2, "articles": 2, "xml_received": 6}},
        "files": {"atti/a.md": "0" * 64, "atti/b.md": "1" * 64},
    }
    return source_dir, previous


def test_fallback_detection_and_carry(tmp_path: Path, monkeypatch) -> None:
    source_dir, previous = _previous_snapshot_fixture(tmp_path)
    candidate_a = replace(
        discover_candidate(
            "Bench", "V", "bench/a.xml",
            (FIXTURES / "codice_penale.xml").read_bytes(), ConversionReport(),
        ),
        collection="Bench", metadata=replace(
            discover_candidate(
                "Bench", "V", "bench/a.xml",
                (FIXTURES / "codice_penale.xml").read_bytes(), ConversionReport(),
            ).metadata, urn="urn:a", codice_redazionale="001A0001",
        ),
    )
    candidates_by_urn = {"urn:a": candidate_a}

    fallbacks, per_collection = pipeline._detect_collection_fallbacks(
        {"Bench": set(candidates_by_urn)}, previous, source_dir
    )
    assert fallbacks == ["Bench"] and per_collection == {"Bench": 1}

    report = ConversionReport()
    snapshot = tmp_path / "snapshot"
    carried_index: dict[str, str] = {}
    memberships: dict[str, set[str]] = {}
    info = pipeline._carry_previous_collection(
        source_dir, "Bench", snapshot, report, carried_index, memberships,
        skip_urns=set(),
    )
    assert info["acts"] == 2
    assert (snapshot / "atti" / "a.md").is_file()
    assert (snapshot / "atti" / "b.md").is_file()
    assert report.hashes["atti/a.md"] and report.hashes["atti/b.md"]
    assert report.document_articles["atti/a.md"] == 1
    assert carried_index == {"urn:a": "atti/a.md", "urn:b": "atti/b.md"}
    assert memberships == {"Bench": {"urn:a", "urn:b"}}
    assert report.internal_links == 2 and report.external_links == 2
    assert report.collections["Bench"]["converted"] == 2


def test_write_indexes_records_fallbacks(tmp_path: Path) -> None:
    report = ConversionReport()
    manifest = write_indexes(tmp_path, [], report, 1, 1, fallbacks=[
        {"collection": "Bench", "acts": 1}
    ])
    assert manifest["fallbacks"] == [{"collection": "Bench", "acts": 1}]


def test_fallback_detection_keeps_collections_that_only_grow(tmp_path: Path) -> None:
    source_dir = tmp_path / "previous"
    (source_dir / "collections").mkdir(parents=True)
    (source_dir / "collections" / "bench.json").write_text(json.dumps(
        {"schema_version": SCHEMA_VERSION, "name": "Bench", "urns": ["urn:a"]}), encoding="utf-8")
    previous = {"by_collection": {"Bench": {"converted": 1, "articles": 1}}}
    # stessa urna piu' una nuova: nessuna perdita, nessun fallback
    candidates_by_urn = {
        "urn:a": replace(
            discover_candidate(
                "Bench", "V", "bench/a.xml",
                (FIXTURES / "codice_penale.xml").read_bytes(), ConversionReport(),
            ), collection="Bench", metadata=replace(
                discover_candidate(
                    "Bench", "V", "bench/a.xml",
                    (FIXTURES / "codice_penale.xml").read_bytes(), ConversionReport(),
                ).metadata, urn="urn:a",
            ),
        ),
        "urn:new": replace(
            discover_candidate(
                "Bench", "V", "bench/new.xml",
                (FIXTURES / "codice_civile.xml").read_bytes(), ConversionReport(),
            ), collection="Bench", metadata=replace(
                discover_candidate(
                    "Bench", "V", "bench/new.xml",
                    (FIXTURES / "codice_civile.xml").read_bytes(), ConversionReport(),
                ).metadata, urn="urn:new",
            ),
        ),
    }
    fallbacks, per_collection = pipeline._detect_collection_fallbacks(
        {"Bench": set(candidates_by_urn)}, previous, source_dir
    )
    assert fallbacks == [] and per_collection == {"Bench": 2}


def test_write_indexes_merges_carried_acts(tmp_path: Path) -> None:
    (tmp_path / "atti").mkdir()
    (tmp_path / "atti" / "098G0401.md").write_text("---\ntipo: LEGGE\ndata: 1998-01-01\n---\n")
    report = ConversionReport()
    manifest = write_indexes(
        tmp_path, [], report, 1, 1,
        carried_index={"urn:carried": {"path": "atti/098G0401.md"}},
    )
    assert manifest["fallbacks"] == []
    assert manifest["by_type"] == {"LEGGE": 1}
    assert manifest["by_year"] == {"1998": 1}
    urn_index = json.loads((tmp_path / "urn-index.json").read_text(encoding="utf-8"))
    assert urn_index["documents"]["urn:carried"]["path"] == "atti/098G0401.md"
    assert urn_index["documents"]["urn:carried"]["codice_redazionale"] == "098G0401"
    assert urn_index["by_codice_redazionale"]["098G0401"][0]["urn"] == "urn:carried"


def test_carry_skips_urns_the_current_render_already_covers(tmp_path: Path, monkeypatch) -> None:
    source_dir, previous = _previous_snapshot_fixture(tmp_path)
    report = ConversionReport()
    snapshot = tmp_path / "snapshot"
    carried_index: dict[str, str] = {}
    memberships: dict[str, set[str]] = {}
    info = pipeline._carry_previous_collection(
        source_dir, "Bench", snapshot, report, carried_index, memberships,
        skip_urns={"urn:a"},
    )
    assert info["acts"] == 1
    assert carried_index == {"urn:b": "atti/b.md"}
    assert (snapshot / "atti" / "b.md").is_file()
    assert not (snapshot / "atti" / "a.md").exists()


def test_fallback_publish_refuses_total_regressions_on_carried_content() -> None:
    def report(external: int, internal: int, converted: int) -> ConversionReport:
        return ConversionReport(
            xml_received=1, converted=converted, urns=converted, editorial_codes=converted,
            external_links=external, internal_links=internal,
        )

    previous = {"counts": {"acts": 1000, "articles": 5000, "internal_links": 7000, "external_links": 4000}}
    # Carrying old documents must never disable the global loss checks.
    with pytest.raises(QualityGateError):
        validate_report(report(3800, 6800, 990), previous)



def test_fallback_uses_all_memberships_instead_of_canonical_owners(tmp_path: Path) -> None:
    source, previous = _previous_snapshot_fixture(tmp_path)
    # Both acts are still in Bench even when another collection owns their canonical XML.
    fallbacks, counts = pipeline._detect_collection_fallbacks(
        {"Bench": {"urn:a", "urn:b"}, "Other": {"urn:a"}}, previous, source
    )
    assert fallbacks == []
    assert counts == {"Bench": 2, "Other": 1}
    # Growth must not conceal replacement of a genuinely published act.
    fallbacks, _ = pipeline._detect_collection_fallbacks(
        {"Bench": {"urn:a", "urn:new", "urn:newer"}}, previous, source
    )
    assert fallbacks == ["Bench"]


def test_fallback_ignores_legacy_memberships_that_were_never_published(tmp_path: Path) -> None:
    source, previous = _previous_snapshot_fixture(tmp_path)
    path = source / "collections" / "bench.json"
    data = json.loads(path.read_text())
    data["urns"].append("urn:never-published")
    path.write_text(json.dumps(data))
    assert pipeline._detect_collection_fallbacks(
        {"Bench": {"urn:a", "urn:b"}}, previous, source
    )[0] == []


def test_indexes_only_list_urns_with_published_documents(tmp_path: Path) -> None:
    (tmp_path / "atti").mkdir()
    (tmp_path / "atti" / "a.md").write_text("---\nurn: urn:carried\n---\n")
    write_indexes(
        tmp_path, [], ConversionReport(), 1, 1,
        memberships={"Bench": {"urn:carried", "urn:discarded"}},
        carried_index={"urn:carried": {"path": "atti/a.md"}},
    )
    assert json.loads((tmp_path / "collections" / "bench.json").read_text())["urns"] == [
        "urn:carried"
    ]


def test_carry_counts_shared_documents_once_and_keeps_both_memberships(tmp_path: Path) -> None:
    source, previous = _previous_snapshot_fixture(tmp_path)
    (source / "collections" / "other.json").write_text(json.dumps(
        {"name": "Other", "urns": ["urn:a", "urn:b"]}
    ))
    report = ConversionReport()
    index: dict[str, str] = {}
    memberships: dict[str, set[str]] = {}
    for name in ("Bench", "Other"):
        pipeline._carry_previous_collection(
            source, name, tmp_path / "output", report, index, memberships,
            skip_urns=set(index),
        )
    pipeline._update_collection_counts(report, memberships, index)
    assert report.converted == report.urns == report.editorial_codes == len(report.hashes) == 2
    assert report.articles == 2
    assert report.internal_links == report.external_links == 2
    assert memberships == {"Bench": {"urn:a", "urn:b"}, "Other": {"urn:a", "urn:b"}}
    assert report.collections["Bench"]["converted"] == report.collections["Other"]["converted"] == 2
    assert report.collections["Bench"]["articles"] == report.collections["Other"]["articles"] == 2


@pytest.mark.parametrize("missing_index", [False, True])
def test_carry_refuses_missing_published_content(tmp_path: Path, missing_index: bool) -> None:
    source, previous = _previous_snapshot_fixture(tmp_path)
    if missing_index:
        (source / "urn-index.json").write_text(json.dumps({"documents": {}}))
        (source / "atti" / "a.md").unlink()
    else:
        (source / "atti" / "b.md").unlink()
    with pytest.raises(QualityGateError, match="Cannot carry"):
        pipeline._carry_previous_collection(
            source, "Bench", tmp_path / "output", ConversionReport(), {}, {}, set()
        )


def test_legacy_counts_are_rebuilt_from_actual_published_content(tmp_path: Path) -> None:
    source, previous = _previous_snapshot_fixture(tmp_path)
    previous["counts"] = {"acts": 4, "articles": 4, "internal_links": 4, "external_links": 4}
    (source / "manifest.json").write_text(json.dumps(previous))
    repaired = pipeline._load_previous_manifest(source)
    assert repaired["counts"] == {
        "acts": 2, "articles": 2, "internal_links": 2, "external_links": 2
    }
    assert repaired["by_collection"]["Bench"]["converted"] == 2
    # Loading a baseline must never rewrite a published manifest.
    assert json.loads((source / "manifest.json").read_text())["counts"]["acts"] == 4


def test_collection_counts_follow_membership_not_canonical_owner() -> None:
    report = ConversionReport(
        converted=1, articles=3, document_articles={"atti/a.md": 3},
        collections={"Owner": {"converted": 1, "articles": 3}, "Other": {"xml_received": 1}},
    )
    pipeline._update_collection_counts(
        report, {"Owner": {"urn:a"}, "Other": {"urn:a"}}, {"urn:a": "atti/a.md"}
    )
    assert report.collections["Other"] == {"xml_received": 1, "converted": 1, "articles": 3}
    assert report.converted == 1 and report.articles == 3


@pytest.mark.parametrize("mode", ["dry_run", "publish", "gate_failure", "report_failure"])
def test_pipeline_carries_overlapping_fallbacks_without_order_loss(
    tmp_path: Path, monkeypatch, mode: str
) -> None:
    source, previous = _previous_snapshot_fixture(tmp_path)
    previous["by_collection"]["Bench"]["xml_received"] = 1
    previous["by_collection"]["Other"] = dict(previous["by_collection"]["Bench"])
    previous["counts"] = {"acts": 2, "articles": 2, "internal_links": 2, "external_links": 2}
    (source / "manifest.json").write_text(json.dumps(previous))
    (source / "collections" / "other.json").write_text(json.dumps(
        {"name": "Other", "urns": ["urn:a", "urn:b"]}
    ))
    original = discover_candidate(
        "Bench", "V", "a.xml", (FIXTURES / "codice_penale.xml").read_bytes(), ConversionReport()
    )
    assert original is not None
    cached = {}
    for name, urn in [("Bench", "urn:a"), ("Other", "urn:b")]:
        candidate = replace(original, collection=name, metadata=replace(original.metadata, urn=urn))
        cached[name.lower()] = pipeline._DiscoveryCheckpoint([candidate], ConversionReport(
            xml_received=1, collections={name: {"xml_received": 1}}
        ), "a" * 64, "V")
    monkeypatch.setattr(pipeline, "fetch_predefined_collections", lambda: [
        {"nomeCollezione": name, "formatoCollezione": "V"} for name in ("Bench", "Other")
    ])
    monkeypatch.setattr(pipeline, "_restore_discovery", lambda path: cached[path.name.split("-")[0]])
    monkeypatch.setattr(pipeline, "_restore_discovery_sources", lambda *args: True)
    monkeypatch.setattr(pipeline, "_download", lambda *args: True)
    monkeypatch.setattr(pipeline, "_load_cache_inventory", lambda *args: {"archives": {
        f"{name}-V-unknown.zip": {"sha256": "a" * 64} for name in cached
    }})
    monkeypatch.setattr(pipeline, "fetch_missing_sources", lambda *args: [])
    monkeypatch.setattr(pipeline, "validate_required_coverage", lambda *args: [])
    history_db = tmp_path / "work/download-cache/history/history.sqlite"
    history_db.parent.mkdir(parents=True)
    history_db.touch()

    def build_artifacts(*args, **kwargs):
        assert kwargs["history_db"] == history_db
        assert mode == "dry_run", "Git publication must skip GitHub release artifacts"
        return []
    monkeypatch.setattr(pipeline, "build_artifacts", build_artifacts)
    monkeypatch.setattr(pipeline, "PUBLISH_TARGET", "git")
    monkeypatch.setattr(pipeline, "GIT_TARGET_URL", "https://git.example.test/owner/repo.git")
    monkeypatch.setattr(pipeline, "git", lambda *args, **kwargs: None)
    monkeypatch.setattr(pipeline, "_collection_fingerprint", lambda *args: {})
    monkeypatch.setattr(pipeline, "build_legacy_archive", lambda *args: pytest.fail(
        "Git publication must skip the legacy release archive"
    ))
    monkeypatch.setattr(pipeline, "stage_snapshot", lambda *args: ("snapshot-tag", "previous"))
    events = []
    monkeypatch.setattr(pipeline, "push_snapshot", lambda *args, **kw: events.append("pushed"))

    def verify_snapshot(snapshot):
        from italia_corpus.source_conditions import SOURCE_CONDITIONS_BYTES

        manifest = json.loads((snapshot / "manifest.json").read_text())
        assert (snapshot / manifest["source_conditions"]).read_bytes() == SOURCE_CONDITIONS_BYTES
        index = json.loads((snapshot / "urn-index.json").read_text())["documents"]
        assert manifest["counts"]["acts"] == len(index) == len(manifest["files"]) == 2
        assert manifest["counts"]["articles"] == 2
        assert {entry["collection"] for entry in manifest["fallbacks"]} == {"Bench", "Other"}
        for name in ("bench", "other"):
            assert json.loads((snapshot / "collections" / f"{name}.json").read_text())["urns"] == [
                "urn:a", "urn:b"
            ]

    def after_publish(snapshot):
        assert events == ["pushed"]
        verify_snapshot(snapshot)
        events.append("callback")

    def run_pipeline():
        return pipeline.publish_normattiva_snapshot(
            str(tmp_path / "work"), None, dry_run=mode == "dry_run",
            baseline=source, on_success=after_publish,
        )

    if mode == "report_failure":
        def fail_report(*args):
            raise QualityGateError("render failed")

        monkeypatch.setattr(pipeline, "validate_report", fail_report)
        monkeypatch.setattr(pipeline, "validate_required_coverage",
                            lambda *args: pytest.fail("coverage ran before report"))
        with pytest.raises(QualityGateError, match="render failed"):
            run_pipeline()
        assert events == []
    elif mode == "gate_failure":
        def fail_gate(*args):
            raise QualityGateError("test gate")

        monkeypatch.setattr(pipeline, "validate_required_coverage", fail_gate)
        with pytest.raises(QualityGateError, match="test gate"):
            run_pipeline()
        assert events == []
    elif mode == "dry_run":
        verify_snapshot(run_pipeline() / "snapshot")
        assert events == []
    else:
        assert not run_pipeline().exists()
        assert events == ["pushed", "callback"]
    assert (tmp_path / "work/reference/normattiva-identities.json").exists() == (mode == "publish")


def test_changed_editorial_code_keeps_published_paths_and_incoming_links(tmp_path: Path) -> None:
    source, _ = _previous_snapshot_fixture(tmp_path)
    original = discover_candidate(
        "Bench", "V", "a.xml", (FIXTURES / "codice_penale.xml").read_bytes(), ConversionReport()
    )
    assert original is not None
    renamed = replace(original, metadata=replace(original.metadata, urn="urn:a", codice_redazionale="NEW"))
    xml = (FIXTURES / "codice_civile.xml").read_text().replace(
        "La capacità giuridica si acquista dal momento della nascita.",
        '<ref href="urn:a#art-1">Riferimento</ref>',
    )
    reference = discover_candidate("Other", "V", "ref.xml", xml.encode(), ConversionReport())
    assert reference is not None
    report = ConversionReport()
    carried: dict[str, str] = {}
    snapshot = tmp_path / "output"
    fresh, fallbacks = pipeline._preserve_regressed_documents(
        source, snapshot, [renamed, reference], report, carried, rendered=False
    )
    assert fresh == [reference]
    assert fallbacks[0]["reason"] == "published path changed"
    render_candidates(fresh, snapshot, report, carried_index=carried)
    assert "(a.md#art-1)" in (snapshot / reference.repo_path).read_text()
    assert not (snapshot / renamed.repo_path).exists()
    assert report.converted == len(report.hashes) == 2


@pytest.mark.parametrize("articles", [0, 1, 2])
def test_document_fallback_only_preserves_real_article_regressions(tmp_path: Path, articles: int) -> None:
    source, _ = _previous_snapshot_fixture(tmp_path)
    original = discover_candidate(
        "Bench", "V", "a.xml", (FIXTURES / "codice_penale.xml").read_bytes(), ConversionReport()
    )
    assert original is not None
    candidate = replace(original, metadata=replace(original.metadata, urn="urn:a", codice_redazionale="a"))
    snapshot = tmp_path / "output"
    (snapshot / "atti").mkdir(parents=True)
    (snapshot / candidate.repo_path).write_text("fresh")
    report = ConversionReport(
        converted=1, urns=1, editorial_codes=1, articles=articles,
        hashes={candidate.repo_path: "fresh"}, document_articles={candidate.repo_path: articles},
        document_links={candidate.repo_path: (0, 0, 0)},
    )
    carried: dict[str, str] = {}
    fresh, fallbacks = pipeline._preserve_regressed_documents(
        source, snapshot, [candidate], report, carried, rendered=True
    )
    assert report.converted == report.urns == len(report.hashes) == 1
    if articles == 0:
        assert not fresh and fallbacks[0]["reason"] == "article coverage decreased"
        assert report.articles == 1
        assert (snapshot / candidate.repo_path).read_text() == (source / candidate.repo_path).read_text()
        assert report.internal_links == report.external_links == 1
    else:
        assert fresh == [candidate] and not fallbacks and not carried
        assert report.articles == articles


def test_document_fallback_refuses_to_overwrite_another_urn(tmp_path: Path) -> None:
    source, _ = _previous_snapshot_fixture(tmp_path)
    original = discover_candidate(
        "Bench", "V", "a.xml", (FIXTURES / "codice_penale.xml").read_bytes(), ConversionReport()
    )
    assert original is not None
    renamed = replace(original, metadata=replace(original.metadata, urn="urn:a", codice_redazionale="NEW"))
    conflicting = replace(original, metadata=replace(original.metadata, urn="urn:other", codice_redazionale="a"))
    with pytest.raises(QualityGateError, match="now collides"):
        pipeline._preserve_regressed_documents(
            source, tmp_path / "output", [renamed, conflicting], ConversionReport(), {}, rendered=False
        )



def test_carry_recovers_a_missing_index_from_published_frontmatter(tmp_path: Path) -> None:
    source, _ = _previous_snapshot_fixture(tmp_path)
    (source / "urn-index.json").write_text(json.dumps({"documents": {}}))
    report = ConversionReport()
    carried: dict[str, str] = {}
    pipeline._carry_previous_collection(source, "Bench", tmp_path / "output", report, carried, {}, set())
    assert carried == {"urn:a": "atti/a.md", "urn:b": "atti/b.md"}
    assert report.converted == 2


def test_index_totals_include_fresh_and_preserved_documents(tmp_path: Path) -> None:
    source, _ = _previous_snapshot_fixture(tmp_path)
    report = ConversionReport()
    candidates = discover_candidates([("Codici", "V", FIXTURES)], report)
    chosen = select_canonical(candidates, report)
    snapshot = tmp_path / "snapshot"
    render_candidates(chosen, snapshot, report)
    carried: dict[str, str] = {}
    pipeline._carry_document(source, snapshot, "urn:a", "atti/a.md", report, carried)
    manifest = write_indexes(
        snapshot, chosen, report, 1, 1,
        carried_index={urn: {"path": path} for urn, path in carried.items()},
    )
    assert sum(manifest["by_type"].values()) == sum(manifest["by_year"].values()) == report.converted


def test_hashing_and_artifacts_never_read_entire_files(tmp_path: Path, monkeypatch) -> None:
    from italia_corpus import snapshot as snapshots
    from italia_corpus.dataset import (
        CHUNK_FIELDS, DEFAULT_CHUNK_MAX_CHARS, DOCUMENT_FIELDS, chunk_records, document_records,
        parquet_schema,
    )
    from collections import Counter

    import pyarrow.parquet as parquet
    import zstandard

    report = ConversionReport()
    chosen = select_canonical(discover_candidates([("Bench", "V", FIXTURES)], report), report)
    snapshot = tmp_path / "snapshot"
    render_candidates(chosen, snapshot, report)
    write_indexes(snapshot, chosen, report, 1, 1)
    snapshots.write_delta(None, json.loads((snapshot / "manifest.json").read_text()), snapshot)
    expected_hash = hashlib.sha256(b"streamed data").hexdigest()
    small = tmp_path / "small"
    small.write_bytes(b"streamed data")
    original = snapshot / "originals" / "2026" / "act.md"
    original.parent.mkdir(parents=True)
    original.write_text((snapshot / chosen[0].repo_path).read_text().replace(
        chosen[0].metadata.urn or "", "urn:original"
    ))
    documents = list(document_records(snapshot))
    chunks = [chunk for document in documents for chunk in chunk_records(document, DEFAULT_CHUNK_MAX_CHARS)]
    reads = Counter()
    open_path = Path.open

    def track_open(path, *args, **kwargs):
        if (
            path.suffix == ".md"
            and (path.is_relative_to(snapshot / "atti") or path.is_relative_to(snapshot / "originals"))
        ):
            reads[path.relative_to(snapshot).as_posix()] += 1
        return open_path(path, *args, **kwargs)

    monkeypatch.setattr(Path, "open", track_open)
    monkeypatch.setattr(Path, "read_bytes", lambda *args: pytest.fail("Unbounded file read"))
    assert snapshots.sha256_file(small) == expected_hash
    artifacts = snapshots.build_artifacts(snapshot, tmp_path / "artifacts")
    for line in (tmp_path / "artifacts" / "SHA256SUMS").read_text().splitlines():
        digest, name = line.split("  ", 1)
        assert snapshots.sha256_file(tmp_path / "artifacts" / name) == digest
    with (tmp_path / "artifacts" / "corpus.jsonl.zst").open("rb") as f:
        with zstandard.ZstdDecompressor().stream_reader(f) as stream:
            records = [json.loads(line) for line in io.TextIOWrapper(stream)]
    assert reads == Counter({
        original.relative_to(snapshot).as_posix(): 1,
        **{candidate.repo_path: 1 for candidate in chosen},
    })
    assert records == [document for document in documents if document["path"].startswith("atti/")]
    corpus_rows = parquet.read_table(tmp_path / "artifacts" / "corpus.parquet")
    assert corpus_rows.schema == parquet_schema(sorted(DOCUMENT_FIELDS))
    assert corpus_rows.to_pylist() == records
    chunk_rows = parquet.read_table(tmp_path / "artifacts" / "chunks.parquet")
    assert chunk_rows.schema == parquet_schema(DOCUMENT_FIELDS + CHUNK_FIELDS)
    assert chunk_rows.to_pylist() == chunks
    with sqlite3.connect(tmp_path / "artifacts" / "corpus.sqlite") as db:
        assert db.execute("SELECT COUNT(*) FROM documents").fetchone()[0] == len(records)
    assert not (tmp_path / "artifacts" / "markdown.tar").exists()
    assert len(artifacts) == 11
    assert {"chunks.jsonl.zst", "chunks.parquet"} <= {p.name for p in artifacts}


def test_upstream_check_ignores_date_changes_and_missing_local_cache(tmp_path: Path, monkeypatch) -> None:
    collection = {"nomeCollezione": "Bench", "formatoCollezione": "V", "dataCreazione": "2026-10-22"}
    monkeypatch.setattr(pipeline, "fetch_predefined_collections", lambda: [collection])
    monkeypatch.setattr(pipeline, "_collection_fingerprint", _fake_probe("content-etag", 123))
    pipeline.store_upstream_fingerprints(tmp_path, [collection])
    collection["dataCreazione"] = "2026-10-23"
    assert not pipeline._discovery_cache_path(tmp_path, collection).exists()
    assert pipeline.upstream_collections_are_cached(tmp_path)


@pytest.mark.parametrize("etag,length", [("", 123), ("etag", 0), ("", 0)])
def test_upstream_check_does_not_trust_incomplete_fingerprints(
    tmp_path: Path, monkeypatch, etag: str, length: int
) -> None:
    collection = {"nomeCollezione": "Bench", "formatoCollezione": "V"}
    monkeypatch.setattr(pipeline, "fetch_predefined_collections", lambda: [collection])
    monkeypatch.setattr(pipeline, "_collection_fingerprint", _fake_probe(etag, length))
    pipeline.store_upstream_fingerprints(tmp_path, [collection])
    assert not pipeline.upstream_collections_are_cached(tmp_path)


def test_upstream_check_detects_collection_removal(tmp_path: Path, monkeypatch) -> None:
    collections = [
        {"nomeCollezione": "Bench", "formatoCollezione": "V"},
        {"nomeCollezione": "Other", "formatoCollezione": "V"},
    ]
    monkeypatch.setattr(pipeline, "_collection_fingerprint", _fake_probe("etag", 123))
    pipeline.store_upstream_fingerprints(tmp_path, collections)
    monkeypatch.setattr(pipeline, "fetch_predefined_collections", lambda: collections[:1])
    assert not pipeline.upstream_collections_are_cached(tmp_path)
    monkeypatch.setattr(pipeline, "fetch_predefined_collections", lambda: [])
    assert not pipeline.upstream_collections_are_cached(tmp_path)


@pytest.mark.parametrize("raw", ["0", "-1", "1.5", "many", "", "２"])
def test_worker_limit_rejects_invalid_values(monkeypatch, raw: str) -> None:
    from italia_corpus.config import _worker_processes
    monkeypatch.setenv("WORKER_PROCESSES", raw)
    with pytest.raises(ValueError, match="WORKER_PROCESSES"):
        _worker_processes()


def test_worker_limit_defaults_to_two_and_accepts_three(monkeypatch) -> None:
    from italia_corpus.config import _worker_processes
    monkeypatch.setattr("os.process_cpu_count", lambda: 3)
    monkeypatch.delenv("WORKER_PROCESSES", raising=False)
    assert _worker_processes() == 2
    monkeypatch.setenv("WORKER_PROCESSES", "3")
    assert _worker_processes() == 3
    monkeypatch.setenv("WORKER_PROCESSES", "999")
    assert _worker_processes() == 3


def test_document_article_counts_round_trip_without_rereading_markdown(tmp_path: Path, monkeypatch) -> None:
    original = discover_candidate(
        "Bench", "V", "a.xml", (FIXTURES / "codice_civile.xml").read_bytes(), ConversionReport()
    )
    assert original is not None
    baseline = tmp_path / "baseline"
    report = ConversionReport()
    render_candidates([original], baseline, report)
    previous = write_indexes(baseline, [original], report, 1, 1)
    assert previous["document_articles"] == report.document_articles
    assert pipeline._load_previous_manifest(baseline)["document_articles"] == report.document_articles
    current = tmp_path / "current"
    fresh_report = ConversionReport()
    render_candidates([original], current, fresh_report)
    original_read = Path.read_text

    def read(path, *args, **kwargs):
        assert path != baseline / original.repo_path, "Cached article count was ignored"
        return original_read(path, *args, **kwargs)

    monkeypatch.setattr(Path, "read_text", read)
    candidates, fallbacks = pipeline._preserve_regressed_documents(
        baseline, current, [original], fresh_report, {}, rendered=True, previous=previous,
    )
    assert candidates == [original] and fallbacks == []


@pytest.mark.parametrize("cached", [None, {"atti/a.md": -1}, {"atti/a.md": True}, {"atti/a.md": "9"}, []])
def test_missing_or_invalid_article_cache_uses_the_published_file(tmp_path: Path, cached) -> None:
    source, _ = _previous_snapshot_fixture(tmp_path)
    original = discover_candidate(
        "Bench", "V", "a.xml", (FIXTURES / "codice_civile.xml").read_bytes(), ConversionReport()
    )
    assert original is not None
    candidate = replace(original, metadata=replace(original.metadata, urn="urn:a", codice_redazionale="a"))
    current = tmp_path / "current"
    (current / "atti").mkdir(parents=True)
    (current / "atti/a.md").write_text("no articles")
    report = ConversionReport(
        converted=1, urns=1, editorial_codes=1, hashes={"atti/a.md": "hash"},
        document_articles={"atti/a.md": 0}, document_links={"atti/a.md": (0, 0, 0)},
    )
    candidates, fallbacks = pipeline._preserve_regressed_documents(
        source, current, [candidate], report, {}, rendered=True,
        previous={"document_articles": cached},
    )
    assert candidates == [] and fallbacks[0]["reason"] == "article coverage decreased"
    assert report.articles == 1



def test_large_checksum_has_bounded_memory(tmp_path: Path) -> None:
    import tracemalloc
    from italia_corpus.snapshot import sha256_file
    path = tmp_path / "large"
    with path.open("wb") as f:
        f.truncate(64 * 1024 * 1024)
    expected = hashlib.sha256()
    block = bytes(1024 * 1024)
    for _ in range(64):
        expected.update(block)
    tracemalloc.start()
    try:
        actual = sha256_file(path)
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    assert actual == expected.hexdigest()
    assert peak < 2 * 1024 * 1024


def test_success_records_pre_run_fingerprints_instead_of_new_upstream_content(tmp_path: Path, monkeypatch) -> None:
    collection = {"nomeCollezione": "Bench", "formatoCollezione": "V", "numeroAtti": 2}
    captured = {"Bench": _fake_probe("built-content", 123)(collection)}
    monkeypatch.setattr(pipeline, "_collection_fingerprint", lambda c: pytest.fail("Post-run probe"))
    pipeline.store_upstream_fingerprints(tmp_path, [collection], captured)
    assert pipeline._load_fingerprints(tmp_path)["collections"] == captured
    monkeypatch.setattr(pipeline, "fetch_predefined_collections", lambda: [collection])
    monkeypatch.setattr(pipeline, "_collection_fingerprint", _fake_probe("new-content", 123))
    assert not pipeline.upstream_collections_are_cached(tmp_path)


def test_download_rejects_changed_etag_in_the_same_edition(tmp_path: Path, monkeypatch) -> None:
    cache = tmp_path / "edition.zip"
    payload = io.BytesIO()
    with zipfile.ZipFile(payload, "w") as archive:
        archive.writestr("act.xml", "<xml/>")
    raw = payload.getvalue()
    offset = len(raw) // 2
    partial = tmp_path / "resumable-V.zip.partial"
    partial.write_bytes(raw[:offset])
    partial.with_suffix(".partial.json").write_text(json.dumps({
        "edition": cache.name, "etag": "old",
    }))
    ranges = []

    class Response:
        def __init__(self, resumed):
            self.status_code = 206 if resumed else 200
            self.headers = {"ETag": "new"}
            if resumed:
                self.headers["Content-Range"] = f"bytes {offset}-{len(raw)-1}/{len(raw)}"

        def __enter__(self):
            return self

        def __exit__(self, *args):
            pass

        def raise_for_status(self):
            pass

        def iter_content(self, size):
            assert self.status_code == 200, "changed ETag response must close without reading"
            yield raw

    def get(*args, headers, **kwargs):
        ranges.append(headers.get("Range"))
        return Response(ranges[-1] is not None)

    monkeypatch.setattr(pipeline.requests, "get", get)
    monkeypatch.setattr(pipeline, "DOWNLOAD_MAX_ATTEMPTS", 2)
    monkeypatch.setattr(pipeline, "DOWNLOAD_RETRY_SLEEP_SEC", 0)
    monkeypatch.setattr(pipeline.shutil, "copy2", lambda *args: pytest.fail("ZIP was copied"))
    params = {"nome": "Resumable", "formatoRichiesta": "V"}
    assert pipeline._download(params, cache, cache) is False
    assert pipeline._download(params, cache, cache) is True
    assert ranges == [f"bytes={offset}-", None]
    assert cache.read_bytes() == raw


@pytest.mark.parametrize(("status", "length"), [(200, 0), (206, 12_345)])
def test_range_probe_uses_status_and_closes_without_reading(monkeypatch, status, length) -> None:
    events = []

    class Response:
        status_code = status
        headers = {"Content-Range": "bytes 0-0/12345", "ETag": "test"}

        def __enter__(self):
            return self

        def __exit__(self, *args):
            events.append("closed")

        def raise_for_status(self):
            pass

        @property
        def content(self):
            pytest.fail("range probe read the response body")

        def iter_content(self, *args):
            pytest.fail("range probe read the response body")

    def get(*args, stream, headers, **kwargs):
        assert stream is True
        assert headers["Range"] == "bytes=0-0"
        return Response()

    monkeypatch.setattr(pipeline.requests, "get", get)
    result = pipeline._collection_fingerprint({"nomeCollezione": "Probe"})

    assert result["length"] == length
    assert events == ["closed"]


class _ProbeResponse:
    """Fake streamable response for the one-byte fingerprint probe."""

    def __init__(self, status_code: int, error: Exception | None = None) -> None:
        self.status_code = status_code
        self.error = error
        self.headers = (
            {"Content-Range": "bytes 0-0/12345", "ETag": "test"} if status_code < 400 else {}
        )

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return None

    def raise_for_status(self) -> None:
        if self.error is not None:
            raise self.error
        if self.status_code >= 400:
            raise pipeline.requests.HTTPError(f"{self.status_code} HTTP error", response=self)


def test_collection_fingerprint_retries_a_transient_503(monkeypatch) -> None:
    sleeps = []
    responses = [_ProbeResponse(503), _ProbeResponse(206)]

    monkeypatch.setattr(pipeline.requests, "get", lambda *args, **kwargs: responses.pop(0))
    monkeypatch.setattr(pipeline.time, "sleep", lambda seconds: sleeps.append(seconds))

    result = pipeline._collection_fingerprint({"nomeCollezione": "Probe", "numeroAtti": 7})

    assert result == {
        "format": "V", "numero_atti": 7, "etag": "test", "length": 12345,
    }
    assert sleeps == [pipeline.DOWNLOAD_RETRY_SLEEP_SEC]


def test_collection_fingerprint_fails_closed_after_persistent_503(monkeypatch) -> None:
    sleeps = []
    calls = []

    def get(*args, **kwargs):
        calls.append(kwargs["headers"])
        return _ProbeResponse(503)

    monkeypatch.setattr(pipeline.requests, "get", get)
    monkeypatch.setattr(pipeline.time, "sleep", lambda seconds: sleeps.append(seconds))

    with pytest.raises(pipeline.requests.HTTPError, match="503 HTTP error"):
        pipeline._collection_fingerprint({"nomeCollezione": "Probe"})

    assert len(calls) == pipeline.DOWNLOAD_MAX_ATTEMPTS
    assert sleeps == [
        pipeline.DOWNLOAD_RETRY_SLEEP_SEC * attempt
        for attempt in range(1, pipeline.DOWNLOAD_MAX_ATTEMPTS)
    ]


def test_collection_fingerprint_does_not_retry_a_404(monkeypatch) -> None:
    calls = []

    def get(*args, **kwargs):
        calls.append(kwargs["headers"])
        return _ProbeResponse(404)

    monkeypatch.setattr(pipeline.requests, "get", get)
    monkeypatch.setattr(
        pipeline.time, "sleep", lambda *_: pytest.fail("404 must not be retried")
    )

    with pytest.raises(pipeline.requests.HTTPError, match="404 HTTP error"):
        pipeline._collection_fingerprint({"nomeCollezione": "Probe"})

    assert len(calls) == 1


def test_collection_fingerprint_retries_a_dropped_connection(monkeypatch) -> None:
    attempts = []

    def get(*args, **kwargs):
        attempts.append(1)
        if len(attempts) == 1:
            raise pipeline.requests.ConnectionError("connection reset")
        return _ProbeResponse(206)

    monkeypatch.setattr(pipeline.requests, "get", get)
    monkeypatch.setattr(pipeline.time, "sleep", lambda *_: None)

    assert pipeline._collection_fingerprint({"nomeCollezione": "Probe"})["etag"] == "test"
    assert len(attempts) == 2


@pytest.mark.parametrize("failure", ["push", "publish", "no_change"])
def test_github_artifacts_follow_staging_and_rollback_follows_push(
    tmp_path: Path, monkeypatch, collection_download, failure: str,
) -> None:
    from types import SimpleNamespace

    events = []
    repo = SimpleNamespace(default_branch="main", full_name="owner/repo")
    monkeypatch.setattr(pipeline, "PUBLISH_TARGET", "github")
    monkeypatch.setattr(pipeline, "TARGET_REPO_NAME", "repo")
    monkeypatch.setattr(pipeline, "GITHUB_USERNAME", "owner")
    monkeypatch.setattr(pipeline, "get_or_create_repo", lambda *args: repo)
    monkeypatch.setattr(pipeline, "_collection_fingerprint", _fake_probe("etag", 1))
    monkeypatch.setattr(pipeline, "git", lambda *args, **kwargs: None)
    monkeypatch.setattr(pipeline, "build_artifacts", lambda *args, **kwargs: events.append("artifacts") or [])
    monkeypatch.setattr(pipeline, "build_legacy_archive", lambda *args: None)
    monkeypatch.setattr(pipeline, "rollback_snapshot", lambda *args: events.append("rollback"))

    def stage(*args):
        events.append("stage")
        return None if failure == "no_change" else ("tag", "previous")

    def push(*args):
        events.append("push")
        if failure == "push":
            raise RuntimeError("push failed")

    def publish(**kwargs):
        events.append("publish")
        raise RuntimeError("publish failed")

    def stage_release(*args):
        events.append("draft")
        return SimpleNamespace(
            update_release=publish, delete_release=lambda: events.append("delete")
        )

    monkeypatch.setattr(pipeline, "stage_snapshot", stage)
    monkeypatch.setattr(pipeline, "push_snapshot", push)
    monkeypatch.setattr(pipeline, "_stage_release", stage_release)
    if failure == "no_change":
        pipeline.publish_normattiva_snapshot(str(tmp_path), object())
        assert events == ["stage"]
    else:
        with pytest.raises(RuntimeError, match=f"{failure} failed"):
            pipeline.publish_normattiva_snapshot(str(tmp_path), object())
        expected = ["stage", "artifacts", "draft", "push"]
        if failure == "publish":
            expected.extend(["publish", "rollback"])
        assert events == [*expected, "delete"]


def test_stage_release_retries_transient_upload_and_cleans_partial_asset(tmp_path: Path, monkeypatch) -> None:
    from types import SimpleNamespace

    artifact = tmp_path / "corpus.sqlite.part001"
    artifact.write_bytes(b"data")
    other = tmp_path / "manifest.json"
    other.write_bytes(b"{}")

    events: list[str] = []
    sleeps: list[float] = []
    attempts = 0
    partial_assets = [
        SimpleNamespace(name=artifact.name, delete_asset=lambda: events.append("delete-partial")),
        SimpleNamespace(name=other.name, delete_asset=lambda: events.append("delete-other")),
    ]

    def upload_asset(path: str, label: str = ""):
        nonlocal attempts
        if Path(path).name == artifact.name:
            attempts += 1
            events.append(f"upload-part-{attempts}")
            if attempts == 1:
                raise pipeline.GithubException(408, {"message": "Upload body timed out due to inactivity"}, None)
        else:
            events.append(f"upload-{Path(path).name}")

    release = SimpleNamespace(
        upload_asset=upload_asset,
        get_assets=lambda: list(partial_assets),
        delete_release=lambda: events.append("delete-release"),
    )
    repo = SimpleNamespace(create_git_release=lambda **kwargs: release)
    monkeypatch.setattr(pipeline.time, "sleep", sleeps.append)

    staged = pipeline._stage_release(repo, "snapshot-2026-12-23", [artifact, other])

    assert staged is release
    assert events == ["upload-part-1", "delete-partial", "upload-part-2", "upload-manifest.json"]
    assert sleeps == [pipeline._RELEASE_UPLOAD_RETRY_SLEEP_SEC]


def test_stage_release_fails_closed_on_non_retryable_or_exhausted_upload(tmp_path: Path, monkeypatch) -> None:
    from types import SimpleNamespace

    artifact = tmp_path / "corpus.sqlite.part001"
    artifact.write_bytes(b"data")
    sleeps: list[float] = []
    monkeypatch.setattr(pipeline.time, "sleep", sleeps.append)

    events: list[str] = []
    def fail_403(path: str, label: str = ""):
        events.append("upload-403")
        raise pipeline.GithubException(403, {"message": "forbidden"}, None)

    release_403 = SimpleNamespace(
        upload_asset=fail_403,
        get_assets=lambda: [],
        delete_release=lambda: events.append("delete-release"),
    )
    repo_403 = SimpleNamespace(create_git_release=lambda **kwargs: release_403)
    with pytest.raises(pipeline.GithubException):
        pipeline._stage_release(repo_403, "snapshot-2026-12-23", [artifact])
    assert events == ["upload-403", "delete-release"]
    assert sleeps == []

    events.clear()
    def fail_502(path: str, label: str = ""):
        events.append("upload-502")
        raise pipeline.GithubException(502, {"message": "bad gateway"}, None)

    release_502 = SimpleNamespace(
        upload_asset=fail_502,
        get_assets=lambda: [],
        delete_release=lambda: events.append("delete-release"),
    )
    repo_502 = SimpleNamespace(create_git_release=lambda **kwargs: release_502)
    with pytest.raises(pipeline.GithubException):
        pipeline._stage_release(repo_502, "snapshot-2026-12-23", [artifact])
    assert events == ["upload-502"] * pipeline._RELEASE_UPLOAD_MAX_ATTEMPTS + ["delete-release"]
    assert sleeps == [
        pipeline._RELEASE_UPLOAD_RETRY_SLEEP_SEC * attempt
        for attempt in range(1, pipeline._RELEASE_UPLOAD_MAX_ATTEMPTS)
    ]


def test_stage_snapshot_copies_only_added_and_modified_acts(tmp_path: Path, monkeypatch) -> None:
    clone = tmp_path / "clone"
    snapshot = tmp_path / "snapshot"
    for root in (clone, snapshot):
        (root / "atti").mkdir(parents=True)
    old = {"same.md": "same\n", "modified.md": "old\n", "removed.md": "remove\n"}
    new = {"same.md": "same\n", "modified.md": "new\n", "added.md": "add\n"}

    for root, files in ((clone, old), (snapshot, new)):
        for name, body in files.items():
            (root / "atti" / name).write_text(body)
        (root / "manifest.json").write_text(json.dumps({"files": {
            f"atti/{name}": hashlib.sha256(body.encode()).hexdigest()
            for name, body in files.items()
        }}))
    (snapshot / "delta.json").write_text(json.dumps({"from": "stale", "to": "stale"}))
    for args in (["init", "-b", "main"], ["config", "user.name", "Test"],
                 ["config", "user.email", "test@example.com"], ["add", "."],
                 ["commit", "-m", "baseline"]):
        git_ops.git(args, str(clone))
    copied = []
    copy2 = git_ops.shutil.copy2
    os_link = git_ops.os.link

    def track_copy(source, destination):
        if Path(source).parent == snapshot / "atti":
            copied.append(Path(source).name)
        return copy2(source, destination)

    def track_link(source, destination):
        if Path(source).parent == snapshot / "atti":
            copied.append(Path(source).name)
        return os_link(source, destination)

    monkeypatch.setattr(git_ops.shutil, "copy2", track_copy)
    monkeypatch.setattr(git_ops.os, "link", track_link)
    assert stage_snapshot(snapshot, clone, []) is not None
    assert copied == ["added.md", "modified.md"]
    assert {path.name: path.read_text() for path in (clone / "atti").iterdir()} == new
    assert git_ops.git(["status", "--porcelain"], str(clone)).stdout == ""


def test_stage_snapshot_disambiguates_existing_same_day_tag(tmp_path: Path) -> None:
    from datetime import date

    clone = tmp_path / "clone"
    snapshot = tmp_path / "snapshot"
    for root in (clone, snapshot):
        (root / "atti").mkdir(parents=True)
    (clone / "atti/doc.md").write_text("v1\n")
    for args in (
        ["init", "-b", "main"],
        ["config", "user.name", "Test"],
        ["config", "user.email", "test@example.com"],
        ["add", "."],
        ["commit", "-m", "baseline"],
    ):
        git_ops.git(args, str(clone))

    (snapshot / "atti/doc.md").write_text("v2\n")
    first = stage_snapshot(snapshot, clone, [])
    assert first is not None
    first_tag, _ = first
    assert first_tag == f"snapshot-{date.today().isoformat()}"

    (snapshot / "atti/doc.md").write_text("v3\n")
    second = stage_snapshot(snapshot, clone, [])
    assert second is not None
    second_tag, _ = second
    assert second_tag == f"snapshot-{date.today().isoformat()}.2"

    (snapshot / "atti/doc.md").write_text("v4\n")
    third = stage_snapshot(snapshot, clone, [])
    assert third is not None
    third_tag, _ = third
    assert third_tag == f"snapshot-{date.today().isoformat()}.3"


@pytest.mark.parametrize("field", ["urn", "codice_redazionale"])
def test_render_rejects_identity_changes(tmp_path: Path, field: str) -> None:
    report = ConversionReport()
    candidate = discover_candidate(
        "Codici", "V", "source.xml", (FIXTURES / "codice_penale.xml").read_bytes(), report
    )
    assert candidate is not None
    candidate = replace(candidate, metadata=replace(candidate.metadata, **{field: "changed"}))
    render_candidates([candidate], tmp_path, report)
    assert report.converted == 0
    assert not (tmp_path / candidate.repo_path).exists()
    assert [error.metric for error in report.errors] == ["render_error"]


def test_required_anchors_are_read_from_rendered_markdown(tmp_path: Path) -> None:
    report = ConversionReport(document_articles={"atti/act.md": 1})
    requirements = tmp_path / "requirements.json"
    requirements.write_text(json.dumps({"required": [
        {"codice_redazionale": "act", "required_anchors": ["art-1"]}
    ]}))
    act = tmp_path / "atti" / "act.md"
    act.parent.mkdir()
    act.write_text('<a id="art-1" data-akn-name="article"></a>\n')
    assert report.document_anchors == {}
    assert validate_required_coverage(report, requirements, tmp_path) == []
    act.unlink()
    with pytest.raises(QualityGateError, match="missing required anchor art-1"):
        validate_required_coverage(report, requirements, tmp_path)


def test_source_xml_text_strips_1mib_nul_padding_and_control_chars() -> None:
    sample = (FIXTURES / "codice_civile.xml").read_bytes()
    padded = sample + b"\x00" * (1024 * 1024 - len(sample))
    assert len(padded) == 1024 * 1024
    expected = sample.decode("utf-8")
    assert converter._source_xml_text(padded) == expected

    dirty = sample.replace(b"Capacit", b"\x00\x01\x08\x0b\x0c\x0e\x1fCapacit") + b"\x00" * 512
    assert converter._source_xml_text(dirty) == expected

    nbsp_prefixed = "\u00a0".encode("utf-8") + sample
    assert converter._source_xml_text(nbsp_prefixed) == "\u00a0" + expected

    b64_dirty = base64.b64encode(dirty)
    assert converter._source_xml_text(b64_dirty) == expected

    mid_xml_truncated = b"o/1911-08-06/1413\"/>" + b" " * (1024 * 1024 - 20)
    with pytest.raises(ValueError, match="exactly 1 MiB and appears truncated"):
        converter._source_xml_text(mid_xml_truncated)


def test_render_cache_reuses_unchanged_documents_and_upgrades_new_links(
    tmp_path: Path, monkeypatch,
) -> None:
    civil_xml = (FIXTURES / "codice_civile.xml").read_text(encoding="utf-8")
    penal_xml = (FIXTURES / "codice_penale.xml").read_text(encoding="utf-8")
    target_urn = "urn:nir:stato:legge:2026-01-01;99"
    citing_xml = civil_xml.replace(
        "La capacità giuridica si acquista dal momento della nascita.",
        f'<ref href="{target_urn}#art-1">Legge 99</ref>',
    )
    archive_root = tmp_path / "archives"
    archive_root.mkdir()
    archive_name = "bench-V-2026-12-10.zip"
    with zipfile.ZipFile(archive_root / archive_name, "w") as zf:
        zf.writestr("citing.xml", citing_xml)
        zf.writestr("penal.xml", penal_xml)

    def make_candidate(member: str, raw: bytes) -> converter.Candidate:
        cand = discover_candidate("Bench", "V", f"Bench/{member}", raw, ConversionReport())
        assert cand is not None
        return replace(cand, content=None, archive_name=archive_name, member_name=member)

    cand_citing = make_candidate("citing.xml", citing_xml.encode("utf-8"))
    cand_penal = make_candidate("penal.xml", penal_xml.encode("utf-8"))
    cache_path = tmp_path / "render-cache.sqlite"

    # 1. Cold render populates cache
    snap1 = tmp_path / "snap1"
    report1 = ConversionReport()
    render_candidates(
        [cand_citing, cand_penal], snap1, report1, archive_root, render_cache_path=cache_path
    )
    assert report1.converted == 2
    assert report1.external_links == 1 and report1.internal_links == 0
    assert f"https://www.normattiva.it/uri-res/N2Ls?{target_urn}#art-1" in (
        snap1 / cand_citing.repo_path
    ).read_text(encoding="utf-8")

    # 2. Steady-state render with identical urn_index must reuse both without opening the ZIP
    snap2 = tmp_path / "snap2"
    report2 = ConversionReport()
    real_zipfile = converter.ZipFile
    monkeypatch.setattr(
        converter, "ZipFile", lambda *args, **kwargs: pytest.fail("ZIP opened on full cache hit")
    )
    render_candidates(
        [cand_citing, cand_penal],
        snap2,
        report2,
        archive_root,
        reuse_source=snap1,
        render_cache_path=cache_path,
    )
    assert report2.hashes == report1.hashes
    assert report2.external_links == report1.external_links == 1
    assert (snap2 / cand_citing.repo_path).read_bytes() == (
        snap1 / cand_citing.repo_path
    ).read_bytes()

    # 3. Adding an unrelated URN still reuses both cached acts without opening their ZIP
    other_xml = penal_xml.replace(
        "urn:nir:stato:regio.decreto:1930-10-19;1398", "urn:nir:stato:legge:2026-02-02;50"
    ).replace("030U1398", "026G0050")
    cand_other = discover_candidate(
        "Bench", "V", "other.xml", other_xml.encode("utf-8"), ConversionReport()
    )
    assert cand_other is not None
    snap3 = tmp_path / "snap3"
    report3 = ConversionReport()
    render_candidates(
        [cand_citing, cand_penal, cand_other],
        snap3,
        report3,
        archive_root,
        reuse_source=snap2,
        render_cache_path=cache_path,
    )
    assert report3.converted == 3

    # 4. Adding the cited target URN must re-render cand_citing and upgrade its link to internal
    monkeypatch.setattr(converter, "ZipFile", real_zipfile)
    target_xml = penal_xml.replace(
        "urn:nir:stato:regio.decreto:1930-10-19;1398", target_urn
    ).replace("030U1398", "026G0099")
    cand_target = discover_candidate(
        "Bench", "V", "target.xml", target_xml.encode("utf-8"), ConversionReport()
    )
    assert cand_target is not None
    snap4 = tmp_path / "snap4"
    report4 = ConversionReport()
    render_candidates(
        [cand_citing, cand_penal, cand_other, cand_target],
        snap4,
        report4,
        archive_root,
        reuse_source=snap3,
        render_cache_path=cache_path,
    )
    assert report4.external_links == 0
    assert report4.internal_links == 1
    assert "(026G0099.md#art-1)" in (snap4 / cand_citing.repo_path).read_text(encoding="utf-8")

    # 5. Corrupted reuse_source file fails closed and re-renders cleanly from ZIP
    (snap4 / cand_penal.repo_path).write_text("corrupted", encoding="utf-8")
    snap5 = tmp_path / "snap5"
    report5 = ConversionReport()
    render_candidates(
        [cand_citing, cand_penal, cand_other, cand_target],
        snap5,
        report5,
        archive_root,
        reuse_source=snap4,
        render_cache_path=cache_path,
    )
    assert report5.hashes[cand_penal.repo_path] == report1.hashes[cand_penal.repo_path]


def test_recover_truncated_member_reuses_existing_recovery_cache(
    tmp_path: Path, monkeypatch,
) -> None:
    recovery_cache = tmp_path / "recovery.xml"
    recovery_cache.write_bytes((FIXTURES / "codice_civile.xml").read_bytes())
    monkeypatch.setattr(
        pipeline, "_fetch_direct_akn", lambda *args: pytest.fail("network called on recovery hit")
    )
    recovered = pipeline._recover_truncated_member(
        object(),
        "Regi decreti",
        "REGIO DECRETO_19420316_262/1942-04-04_042U0262_VIGENZA_2026-08-10_V0.xml",
        "2026-08-10",
        recovery_cache,
    )
    assert recovered is not None
    candidate, report = recovered
    assert candidate.xml_path == recovery_cache
    assert candidate.metadata.codice_redazionale == "042U0262"
    assert candidate.xml_sha256
    assert report.errors == []


def test_prune_download_cache_optionally_prunes_stale_recovery_files(tmp_path: Path) -> None:
    cache = tmp_path / "cache"
    recovery = cache / "recovery"
    recovery.mkdir(parents=True)
    (recovery / "keep.xml").write_text("<akomaNtoso/>", encoding="utf-8")
    (recovery / "stale.xml").write_text("<akomaNtoso/>", encoding="utf-8")
    pipeline._prune_download_cache(cache, set(), set(), {"keep.xml"})
    assert (recovery / "keep.xml").exists()
    assert not (recovery / "stale.xml").exists()


def test_publish_normattiva_snapshot_stops_cleanly_at_deadline_and_keeps_checkpoints(
    tmp_path: Path, monkeypatch,
) -> None:
    col1 = {
        "nomeCollezione": "Codici", "formatoCollezione": "V",
        "formatiDisponibili": ["V"], "dataCreazione": "2026-12-10",
    }
    col2 = {
        "nomeCollezione": "Leggi", "formatoCollezione": "V",
        "formatiDisponibili": ["V"], "dataCreazione": "2026-12-10",
    }
    payloads = {}
    for name, fixture in (("Codici", "codice_civile.xml"), ("Leggi", "codice_penale.xml")):
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w") as zf:
            zf.writestr(fixture, (FIXTURES / fixture).read_bytes())
        payloads[name] = buf.getvalue()

    class Response:
        status_code = 200
        headers: dict[str, str] = {}

        def __init__(self, raw: bytes) -> None:
            self._raw = raw

        def __enter__(self):
            return self

        def __exit__(self, *args):
            pass

        def raise_for_status(self) -> None:
            pass

        def iter_content(self, size: int):
            yield self._raw

    monkeypatch.setattr(
        pipeline.requests, "get", lambda *args, params, **kwargs: Response(payloads[params["nome"]])
    )
    monkeypatch.setattr(pipeline, "DOWNLOAD_MAX_ATTEMPTS", 1)
    monkeypatch.setattr(pipeline, "fetch_predefined_collections", lambda: [col1, col2])
    monkeypatch.setattr(pipeline, "fetch_missing_sources", lambda *args: [])
    monkeypatch.setattr(pipeline, "validate_required_coverage", lambda *args: [])
    monkeypatch.setattr(pipeline, "build_artifacts", lambda *args, **kwargs: [])
    monkeypatch.delenv("GAZZETTA_SERIES", raising=False)

    cache = tmp_path / "cache"
    work = tmp_path / "work"
    expired = {"value": False}
    monkeypatch.setattr(
        pipeline, "_deadline_reached", lambda deadline: deadline is not None and expired["value"]
    )
    real_cache_discovery = pipeline._cache_discovery

    def cache_then_expire(path: Path, checkpoint) -> None:
        real_cache_discovery(path, checkpoint)
        expired["value"] = True

    monkeypatch.setattr(pipeline, "_cache_discovery", cache_then_expire)

    with pytest.raises(pipeline.SnapshotDeadlineReached) as exc_info:
        pipeline.publish_normattiva_snapshot(
            str(work), None, dry_run=True, download_cache=cache, deadline_monotonic=150.0
        )
    assert exc_info.value.phase == "discovery"
    assert exc_info.value.completed_collections == 1
    assert exc_info.value.total_collections == 2
    assert exc_info.value.saved_checkpoints == 1
    assert pipeline._discovery_cache_path(cache, col1).is_file()
    assert not pipeline._discovery_cache_path(cache, col2).is_file()


def test_render_candidates_and_build_artifacts_respect_deadline_monotonic(tmp_path: Path) -> None:
    from italia_corpus import snapshot as snapshots

    report = ConversionReport()
    chosen = select_canonical(discover_candidates([("Bench", "V", FIXTURES)], report), report)
    cache_path = tmp_path / "render-cache.sqlite"
    with pytest.raises(converter.SnapshotDeadlineReached):
        render_candidates(
            chosen, tmp_path / "snap-cut", report, render_cache_path=cache_path, deadline_monotonic=0.0
        )
    assert not cache_path.exists()

    snap = tmp_path / "snap"
    render_candidates(chosen, snap, ConversionReport())
    manifest = write_indexes(snap, chosen, ConversionReport(), 1, 1)
    snapshots.write_delta(None, manifest, snap)
    with pytest.raises(converter.SnapshotDeadlineReached):
        snapshots.build_artifacts(snap, tmp_path / "artifacts", deadline_monotonic=0.0)


def test_snapshot_sqlite_indexes_exist_after_build(tmp_path: Path) -> None:
    report = ConversionReport()
    chosen = select_canonical(discover_candidates([("Bench", "V", FIXTURES)], report), report)
    snap = tmp_path / "snap"
    render_candidates(chosen, snap, report)
    db_path = tmp_path / "corpus.sqlite"
    build_sqlite(snap, db_path)
    with sqlite3.connect(db_path) as db:
        indexes = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='index'")}
        assert {"documents_filters", "articles_validity"} <= indexes
        assert db.execute("SELECT COUNT(*) FROM documents_fts WHERE documents_fts MATCH 'omicidio'").fetchone()[0] >= 1
        assert db.execute("SELECT COUNT(*) FROM articles_fts WHERE articles_fts MATCH 'omicidio'").fetchone()[0] >= 1


@pytest.mark.parametrize("length", [4093, 4094, 4095, 8191, 20000])
def test_read_frontmatter_across_buffer_boundary(tmp_path, length):
    from italia_corpus.frontmatter import MissingFrontmatterError, read_frontmatter

    path = tmp_path / "long.md"
    title = "è" * (length - len("---\ntitolo: "))
    prefix = f"---\r\ntitolo: {title}"
    path.write_bytes((prefix + "\r\n---\r\nbody").encode())
    assert read_frontmatter(path) == {"titolo": title}
    path.write_bytes(prefix.encode())
    with pytest.raises(MissingFrontmatterError):
        read_frontmatter(path)


def test_dated_search_deduplicates_before_limit_and_preserves_json(tmp_path, capsys):
    from italia_corpus.snapshot import _snapshot_database

    database = tmp_path / "corpus.sqlite"
    with _snapshot_database(database) as db:
        for urn in ("b", "a", "expired"):
            db.execute("INSERT INTO documents(urn,codice_redazionale,titolo,path,text) "
                       "VALUES (?,?,'Titolo','path','Testo completo')", (urn, urn))
            for anchor in ("art-1", "art-2"):
                end = "2021-01-01" if urn == "expired" else None
                db.execute("INSERT INTO articles VALUES (?,?,1,'2020-01-01',?,'legge')",
                           (urn, anchor, end))
                db.execute("INSERT INTO articles_fts VALUES (?,?,1,'legge')", (urn, anchor))
    args = ["search", "legge", "--database", str(database), "--vigente-al", "2021-01-01"]
    assert cli_main(args) == 0
    assert capsys.readouterr().out == "a\nTitolo\n\nb\nTitolo\n"
    assert cli_main(["--json", *args, "--limit", "2"]) == 0
    rows = json.loads(capsys.readouterr().out)
    assert [r["urn"] for r in rows] == ["a", "b"]
    assert all(r["text"] == "Testo completo" for r in rows)


def test_release_full_text_and_publication_indexes(tmp_path, monkeypatch, capsys):
    from italia_corpus import gazzetta_archive, hf_publish, runner

    snapshot = tmp_path / "source"
    (snapshot / "atti").mkdir(parents=True)
    release = tmp_path / "release"
    release.mkdir()
    database = release / "corpus.sqlite"
    for code, urn, source in (
        ("01", "urn:nir:a", "Normattiva"), ("01", "urn:nir:b", "Normattiva"),
        ("03", "urn:nir:c", "Gazzetta Ufficiale"), ("04", "urn:nir:d", "Normattiva"),
    ):
        day = "null" if code == "04" else "2026-01-02"
        (snapshot / "atti" / f"{urn[-1]}.md").write_text(
            f"---\nurn: {urn}\ncodice_redazionale: {code}\nfonte: {source}\n"
            f"data_pubblicazione: {day}\ntitolo: Prova\n---\n"
            '<a id="art-1" data-akn-name="article"></a>\n## Art. 1\nOriginale.\n'
        )
    expected = hf_publish.normattiva_identity_index(snapshot)
    assert expected == {("01", "2026-01-02"): {"urn:nir:a", "urn:nir:b"}}
    build_sqlite(snapshot, database)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("NORMATTIVA_REFERENCE_PATH", "release")
    assert runner._normattiva_reference_path() == Path("release")
    assert hf_publish.normattiva_identity_index(Path("release")) == expected
    assert gazzetta_archive._load_normattiva_skip_set(release, tmp_path) == set(expected)
    with sqlite3.connect(database) as db:
        for table in ("documents_fts", "articles_fts"):
            db.execute(f"INSERT INTO {table}({table},rank) VALUES('integrity-check',1)")
            assert db.execute(
                f"SELECT count(*) FROM {table} WHERE {table} MATCH 'Originale'"
            ).fetchone() == (4,)
    args = ["--database", str(database)]
    assert cli_main(["--json", "get", "--urn", "urn:nir:a", *args]) == 0
    record = json.loads(capsys.readouterr().out)
    assert "fonte" not in record and "data_pubblicazione" not in record
    assert cli_main(["--json", "search", "Originale", *args]) == 0
    assert json.loads(capsys.readouterr().out)[0] == record
    assert cli_main(["search", "Originale", "--vigente-al", "2026-01-03", *args]) == 1
    assert cli_main(["search", '"', "--vigente-al", "2026-01-03", *args]) == 2


def test_search_legacy_release_with_independent_fts_rowids(tmp_path, capsys):
    database = tmp_path / "legacy.sqlite"
    with sqlite3.connect(database) as db:
        db.executescript("""
            CREATE TABLE documents(urn TEXT, titolo TEXT);
            CREATE VIRTUAL TABLE documents_fts USING fts5(urn UNINDEXED, titolo, text);
            CREATE TABLE articles(document_urn TEXT, anchor TEXT, version, valid_from, valid_to);
            CREATE VIRTUAL TABLE articles_fts USING fts5(
                document_urn UNINDEXED, anchor UNINDEXED, version UNINDEXED, text
            );
            INSERT INTO documents VALUES ('a','Titolo');
            INSERT INTO documents_fts(rowid,urn,titolo,text) VALUES (9,'a','Titolo','legge');
            INSERT INTO articles VALUES ('a','art-1',1,'2020-01-01',NULL);
            INSERT INTO articles_fts(rowid,document_urn,anchor,version,text)
                VALUES (7,'a','art-1',1,'legge');
        """)
    for command in (["get", "--urn", "a"], ["search", "legge"]):
        assert cli_main(["--json", *command, "--database", str(database)]) == 0
        record = {"urn": "a", "titolo": "Titolo"}
        assert json.loads(capsys.readouterr().out) == (record if command[0] == "get" else [record])
    for dates in ([], ["--vigente-al", "2021-01-01"]):
        assert cli_main(["search", "legge", "--database", str(database), *dates]) == 0
        assert capsys.readouterr().out == "a\nTitolo\n"


def test_release_full_text_search_across_batches_and_article_versions(tmp_path, capsys):
    from italia_corpus.snapshot import _snapshot_database, _SqliteBatchWriter

    database = tmp_path / "corpus.sqlite"
    with _snapshot_database(database) as db:
        writer = _SqliteBatchWriter(db, doc_batch=2, art_batch=3)
        for i in range(7):
            writer.add_record(f"atti/{i}.md", {
                "urn": f"urn:{i}", "codice_redazionale": str(i), "titolo": f"Titolo {i}",
                "text": (
                    '<a id="art-1" data-akn-name="article" data-valid-from="2000-01-01" '
                    'data-valid-to="2010-01-01"></a>\n## Art. 1\nVecchio\n'
                    '<a id="art-1" data-akn-name="article" data-valid-from="2010-01-01"></a>\n'
                    f"## Art. 1\nNuovo testo numero {i}"
                ),
            })
        writer.flush()
    with sqlite3.connect(database) as db:
        for table in ("documents_fts", "articles_fts"):
            db.execute(f"INSERT INTO {table}({table},rank) VALUES('integrity-check',1)")
        assert db.execute(
            "SELECT document_urn,version FROM articles_fts "
            "WHERE articles_fts MATCH 'Nuovo' ORDER BY rowid"
        ).fetchall() == [(f"urn:{i}", 2) for i in range(7)]
    options = ["--database", str(database), "--vigente-al", "2010-01-01"]
    assert cli_main(["search", "Vecchio", *options]) == 1
    assert cli_main(["--json", "search", "Nuovo", *options]) == 0
    assert [row["urn"] for row in json.loads(capsys.readouterr().out)] == [
        f"urn:{i}" for i in range(7)
    ]


def test_recover_missing_from_history_restores_omitted_act_and_fails_closed(tmp_path: Path) -> None:
    from italia_corpus.history_sync import _key

    xml = (Path(__file__).parent / "fixtures/complex.xml").read_text(encoding="utf-8")
    discovered = discover_candidate("DPR", "V", "sample.xml", xml.encode("utf-8"), ConversionReport())
    assert discovered is not None
    urn = discovered.metadata.urn
    code = discovered.metadata.codice_redazionale
    assert urn and code

    source_dir = tmp_path / "baseline"
    (source_dir / "collections").mkdir(parents=True)
    (source_dir / "collections" / "dpr.json").write_text(
        json.dumps({"urns": [urn]}), encoding="utf-8"
    )
    previous = {"by_collection": {"DPR": {"converted": 1}}}
    published = {urn: {"path": discovered.repo_path}}

    history_root = tmp_path / "history"
    archive_name = f"{_key('DPR')}-M"
    fingerprint = {"etag": "dpr-m", "length": 123}
    token = hashlib.sha256(json.dumps(fingerprint, sort_keys=True).encode()).hexdigest()
    archive_dir = history_root / "archives" / token
    archive_dir.mkdir(parents=True)
    member = f"DPR_20000630_230/2000-08-22_{code}_VIGENZA_2020-06-30_V6.xml"
    xml_bytes = xml.encode("utf-8")
    with zipfile.ZipFile(archive_dir / f"{archive_name}.zip", "w") as zf:
        zf.writestr(member, xml_bytes)
    md = akn_xml_to_markdown(xml, {}, discovered.repo_path)[1].encode("utf-8")
    md_sha = hashlib.sha256(md).hexdigest()
    src_sha = hashlib.sha256(xml_bytes).hexdigest()

    with sqlite3.connect(history_root / "history.sqlite") as db:
        db.execute(
            "CREATE TABLE versions (archive TEXT, member TEXT, code TEXT, urn TEXT, day TEXT, "
            "event TEXT, source_sha256 TEXT, markdown_sha256 TEXT, markdown BLOB, "
            "publication TEXT NOT NULL DEFAULT '')"
        )
        db.execute(
            "INSERT INTO versions VALUES (?,?,?,?,?,?,?,?,?,?)",
            (archive_name, member, code, urn, "2020-06-30", "versione", src_sha, md_sha, zlib.compress(md), "2000-08-22"),
        )
    (history_root / "state.json").write_text(
        json.dumps({
            "events": {f"{code}/2020-06-30/versione": [urn, "body", md_sha]},
            "publications": {code: "2000-08-22"},
        }),
        encoding="utf-8",
    )
    history_report = {"fingerprints": {archive_name: fingerprint}, "sources": {archive_name: "0" * 64}}

    memberships: dict[str, set[str]] = {"DPR": set()}
    retained: list[pipeline.Candidate] = []
    report = ConversionReport()

    def retain(cands: list[pipeline.Candidate]) -> None:
        for cand in cands:
            memberships.setdefault(cand.collection, set()).add(cand.metadata.urn or "")
            retained.append(cand)

    recovered = pipeline._recover_missing_from_history(
        memberships, previous, source_dir, published, history_root, history_report, retain, report,
    )
    assert recovered == 1
    assert urn in memberships["DPR"]
    assert len(retained) == 1 and retained[0].metadata.urn == urn
    assert pipeline._detect_collection_fallbacks(memberships, previous, source_dir, published)[0] == []

    # Fail-closed: if the verified archive is missing, the act is NOT restored and FALLBACK still triggers.
    (archive_dir / f"{archive_name}.zip").unlink()
    memberships_fail: dict[str, set[str]] = {"DPR": set()}
    retained_fail: list[pipeline.Candidate] = []
    recovered_fail = pipeline._recover_missing_from_history(
        memberships_fail, previous, source_dir, published, history_root, history_report,
        lambda cands: retained_fail.extend(cands), ConversionReport(),
    )
    assert recovered_fail == 0
    assert retained_fail == []
    assert pipeline._detect_collection_fallbacks(memberships_fail, previous, source_dir, published)[0] == ["DPR"]


def test_akn_rendering_preserves_nums_subanchors_dedup_preface_date_and_eu_refs() -> None:
    from italia_corpus.akn import body_to_markdown, extract_frontmatter, parse_akn_xml
    from italia_corpus.refs import RefContext, normalize_fragment, resolve_ref, urn_nir_eu_to_celex

    xml = """<?xml version="1.0" encoding="UTF-8"?>
<akomaNtoso xmlns="http://docs.oasis-open.org/legaldocml/ns/akn/3.0">
  <act name="decretoLegislativo">
    <meta>
      <identification source="#normattiva">
        <FRBRWork>
          <FRBRthis value="urn:nir:stato:decreto.legislativo:2023-03-31;36"/>
          <FRBRuri value="urn:nir:stato:decreto.legislativo:2023-03-31;36"/>
          <FRBRdate date="2023-03-31" name="atto"/>
          <FRBRnumber value="36"/>
          <FRBRname value="DECRETO LEGISLATIVO"/>
        </FRBRWork>
        <FRBRExpression>
          <FRBRdate date="2023-04-01" name="vigenza"/>
        </FRBRExpression>
      </identification>
      <proprietary source="#normattiva">
        <redazionale>
          <codiceRedazionale>23G00044</codiceRedazionale>
          <dataPubblicazione>2023-03-31</dataPubblicazione>
        </redazionale>
      </proprietary>
    </meta>
    <preface>
      <longTitle><p><docTitle>Codice dei contratti pubblici</docTitle></p></longTitle>
      <authorialNote eId="note_1"><p>Entrata in vigore del provvedimento: 01/04/2023</p></authorialNote>
    </preface>
    <preamble>
      <citations><citation><p>Visto il regolamento;</p></citation></citations>
      <recitals><recital><p>Considerato che occorre;</p></recital></recitals>
      <formula><p>Emana il seguente decreto:</p></formula>
    </preamble>
    <body>
      <article eId="art_1">
        <num>Art. 1</num>
        <heading>Principio del risultato</heading>
        <paragraph eId="art_1__para_1">
          <num>1.</num>
          <content><p>  Le\xa0stazioni appaltanti perseguono il risultato.  </p></content>
        </paragraph>
        <paragraph eId="art_1__para_2">
          <num>2.</num>
          <list>
            <point eId="art_1__para_2.__point_a">
              <num>a)</num>
              <content><p>massima tempestività;</p></content>
            </point>
            <point eId="art_1__para_2.__point_1">
              <num>1)</num>
              <content><p>rinvio al <ref href="urn:nir:eu:regolamento:2016;679">GDPR</ref> e <ref href="urn:nir:stato:decreto.legislativo:2023-03-31;36#art_62bis">art. 62-bis</ref>.</p></content>
            </point>
          </list>
        </paragraph>
      </article>
      <article eId="art_1">
        <num>Art. 1</num>
        <paragraph eId="art_1_dup__para_1">
          <num>1.</num>
          <content><p>Duplicato in allegato.</p></content>
        </paragraph>
      </article>
    </body>
  </act>
</akomaNtoso>"""

    root = parse_akn_xml(xml)
    fm = extract_frontmatter(root, "V")
    assert fm.entrata_in_vigore == "2023-04-01"
    fm_hist = extract_frontmatter(root, "V", historical=True)
    assert fm_hist.entrata_in_vigore is None

    urn_index = {
        "urn:nir:stato:decreto.legislativo:2023-03-31;36": "atti/23G00044.md",
        "urn:eurlex:celex:32016R0679": "atti/32016R0679.md",
    }
    body, stats = body_to_markdown(root, RefContext(urn_index, "atti/23G00044.md"))
    assert stats.unsupported_tags == set()
    assert "\xa0" not in body
    assert '<a id="art-1-com1" data-akn-num="1."></a>\n1. Le stazioni appaltanti perseguono il risultato.' in body
    assert '<a id="art-1-com2" data-akn-num="2."></a>\n2.\n\n<a id="art-1-com2-leta" data-akn-num="a)"></a>\na) massima tempestività;' in body
    assert '<a id="art-1-com2-num1" data-akn-num="1)"></a>\n1) rinvio al [GDPR](32016R0679.md)' in body
    assert "[art. 62-bis](23G00044.md#art-62-bis)" in body
    # Duplicate article anchor gets deduplicated.
    assert '<a id="art-1" data-akn-name="article"></a>' in body
    assert '<a id="art-1-2" data-akn-name="article"></a>' in body

    # Historical rendering keeps legacy format without paragraph/point <num> prefixes
    # and preserves legacy ordinal fragments so anchors and refs stay digest-stable.
    hist_body, _ = body_to_markdown(root, RefContext(urn_index, "atti/23G00044.md"), historical=True)
    assert "data-akn-num" not in hist_body
    assert "art-1-com1" not in hist_body
    assert "[art. 62-bis](23G00044.md#art-62bis)" in hist_body
    assert "#art-62-bis" not in hist_body
    from italia_corpus.law_history import same_wording
    assert same_wording("---\nurn: x\n---\n\n" + hist_body, "---\nurn: x\n---\n\n" + body)

    # Ref helpers directly.
    assert normalize_fragment("art-62bis") == "art-62-bis"
    assert normalize_fragment("com2ter") == "com2-ter"
    assert resolve_ref(
        "urn:nir:stato:decreto.legislativo:2023-03-31;36#art_62bis-com2",
        "art. 62-bis",
        RefContext(urn_index, "atti/23G00044.md"),
        normalize_ordinals=False,
    ) == "[art. 62-bis](23G00044.md#art-62bis-com2)"
    assert urn_nir_eu_to_celex("urn:nir:eu:regolamento:2016;679") == "32016R0679"
    assert urn_nir_eu_to_celex("urn:nir:eu:direttiva:2014;24") == "32014L0024"
    link, kind = resolve_ref(
        "urn:nir:eu:regolamento:2016;679", "GDPR", RefContext(urn_index, "atti/23G00044.md"),
        with_kind=True,
    )
    assert link == "[GDPR](32016R0679.md)" and kind == "internal"


def test_render_cache_selective_invalidation_and_hardlink_reuse(tmp_path: Path) -> None:
    def make_xml(code: str, urn: str, body_xml: str) -> bytes:
        return (
            '<?xml version="1.0" encoding="UTF-8"?>'
            '<akomaNtoso xmlns="http://docs.oasis-open.org/legaldocml/ns/akn/3.0"'
            ' xmlns:eli="http://data.europa.eu/eli/ontology#"><act name="legge">'
            '<meta><identification source="#n"><FRBRWork>'
            f'<FRBRalias name="urn:nir" value="{urn}"/>'
            '</FRBRWork></identification>'
            f'<proprietary source="#n"><eli:id_local>{code}</eli:id_local></proprietary></meta>'
            '<preface><docType>LEGGE</docType><docNumber>1</docNumber>'
            '<docDate date="2020-01-01"/><docTitle>Test</docTitle></preface>'
            f'<body><article eId="art_1"><num>Art. 1</num>{body_xml}</article></body>'
            '</act></akomaNtoso>'
        ).encode("utf-8")

    urn_a = "urn:nir:stato:legge:2020-01-01;1"
    urn_b = "urn:nir:stato:legge:2020-01-01;2"
    urn_c = "urn:nir:stato:legge:2020-01-01;3"
    dir1 = tmp_path / "acts1"
    dir1.mkdir()
    (dir1 / "a.xml").write_bytes(make_xml("20G00001", urn_a, f'<paragraph><content><p>Vedi <ref href="{urn_b}">B</ref>.</p></content></paragraph>'))
    (dir1 / "b.xml").write_bytes(make_xml("20G00002", urn_b, "<paragraph><content><p>Testo B.</p></content></paragraph>"))
    (dir1 / "c.xml").write_bytes(make_xml("20G00003", urn_c, "<paragraph><content><p>Testo indipendente C.</p></content></paragraph>"))

    cache_path = tmp_path / "render-cache.sqlite"
    snap1 = tmp_path / "snap1"
    rep1 = ConversionReport()
    cands1 = select_canonical(discover_candidates([("Leggi", "V", dir1)], rep1), rep1)
    render_candidates(cands1, snap1, rep1, render_cache_path=cache_path)
    assert "(20G00002.md)" in (snap1 / "atti/20G00001.md").read_text(encoding="utf-8")

    # Remove B: only A linked to B, so C must stay a hardlinked cache hit while A re-renders.
    dir2 = tmp_path / "acts2"
    dir2.mkdir()
    (dir2 / "a.xml").write_bytes(make_xml("20G00001", urn_a, f'<paragraph><content><p>Vedi <ref href="{urn_b}">B</ref>.</p></content></paragraph>'))
    (dir2 / "c.xml").write_bytes(make_xml("20G00003", urn_c, "<paragraph><content><p>Testo indipendente C.</p></content></paragraph>"))

    snap2 = tmp_path / "snap2"
    rep2 = ConversionReport()
    cands2 = select_canonical(discover_candidates([("Leggi", "V", dir2)], rep2), rep2)
    render_candidates(cands2, snap2, rep2, render_cache_path=cache_path, reuse_source=snap1)
    # A re-rendered to external link because B disappeared.
    a_md = (snap2 / "atti/20G00001.md").read_text(encoding="utf-8")
    assert "(20G00002.md)" not in a_md and "normattiva.it" in a_md
    # C reused snap1 via hardlink (same inode).
    assert (snap1 / "atti/20G00003.md").stat().st_ino == (snap2 / "atti/20G00003.md").stat().st_ino
    assert (snap1 / "atti/20G00001.md").stat().st_ino != (snap2 / "atti/20G00001.md").stat().st_ino


def test_discovery_checkpoint_persists_member_meta_and_finds_latest(tmp_path: Path) -> None:
    xml_template = (Path(__file__).parent / "fixtures/complex.xml").read_text(encoding="utf-8")
    xml_a = xml_template.encode("utf-8")
    xml_b = xml_template.replace("2000-06-30;230", "2000-06-30;231").replace("000G0286", "000G0287").encode("utf-8")

    z1 = tmp_path / "v1.zip"
    with zipfile.ZipFile(z1, "w") as zf:
        zf.writestr("a.xml", xml_a)
        zf.writestr("b.xml", xml_b)

    rep = ConversionReport()
    cands = [
        c for name, raw in (("a.xml", xml_a), ("b.xml", xml_b))
        if (c := discover_candidate("DPR", "V", name, raw, rep)) is not None
    ]
    with zipfile.ZipFile(z1) as zf:
        meta = {info.filename: (info.CRC, info.file_size) for info in zf.infolist()}

    cache_dir = tmp_path / "cache"
    col = {"nomeCollezione": "DPR", "formatoCollezione": "V", "dataCreazione": "2026-12-20"}
    ckpt_path = pipeline._discovery_cache_path(cache_dir, col, "V")
    sha = hashlib.sha256(z1.read_bytes()).hexdigest()
    pipeline._cache_discovery(
        ckpt_path, pipeline._DiscoveryCheckpoint(cands, rep, sha, "V", meta)
    )

    restored = pipeline._latest_discovery_checkpoint(cache_dir, "DPR", "V")
    assert restored is not None
    assert restored.archive_sha256 == sha
    assert restored.member_meta == meta
    assert len(restored.candidates) == 2


def test_article_validity_from_history_and_entry_into_force(tmp_path: Path) -> None:
    import pyarrow.parquet as pq
    import zstandard
    from italia_corpus import hf_publish, history, snapshot as snapshots

    snap = tmp_path / "snap"
    (snap / "atti").mkdir(parents=True)
    urn_hist = "urn:nir:stato:legge:2000-01-01;1"
    urn_eif = "urn:nir:stato:legge:2023-03-31;36"
    (snap / "atti" / "00G00001.md").write_text(
        f"---\nurn: {urn_hist}\ncodice_redazionale: 00G00001\ntipo: LEGGE\ntitolo: Legge storica\n---\n\n"
        '<a id="art-1" data-akn-name="article"></a>\n## Art. 1\n\nTesto invariato.\n\n'
        '<a id="art-2" data-akn-name="article"></a>\n## Art. 2\n\nTesto modificato.\n',
        encoding="utf-8",
    )
    (snap / "atti" / "23G00044.md").write_text(
        f"---\nurn: {urn_eif}\ncodice_redazionale: 23G00044\ntipo: DECRETO LEGISLATIVO\n"
        "entrata_in_vigore: 2023-04-01\ntitolo: Codice\n---\n\n"
        '<a id="art-1" data-akn-name="article"></a>\n## Art. 1\n\nTesto vigente.\n',
        encoding="utf-8",
    )

    # Create a history.sqlite using deduplicated zstd markdown_blobs.
    hist_db = tmp_path / "history.sqlite"
    md_v1 = (
        f"---\nurn: {urn_hist}\n---\n\n"
        '<a id="art-1" data-akn-name="article"></a>\n## Art. 1\n\nTesto invariato.\n\n'
        '<a id="art-2" data-akn-name="article"></a>\n## Art. 2\n\nTesto originario.\n'
    ).encode("utf-8")
    md_v2 = (
        f"---\nurn: {urn_hist}\n---\n\n"
        '<a id="art-1" data-akn-name="article"></a>\n## Art. 1\n\nTesto invariato.\n\n'
        '<a id="art-2" data-akn-name="article"></a>\n## Art. 2\n\nTesto modificato.\n'
    ).encode("utf-8")
    with sqlite3.connect(hist_db) as db:
        history._schema(db)
        for day, member, md in (("2000-01-15", "v1.xml", md_v1), ("2022-06-01", "v2.xml", md_v2)):
            sha = hashlib.sha256(md).hexdigest()
            db.execute("INSERT OR IGNORE INTO markdown_blobs VALUES (?,?)", (sha, history.compress_markdown_blob(md)))
            db.execute(
                "INSERT INTO versions(archive,member,code,urn,day,event,articles,source_sha256,"
                "body_sha256,markdown_sha256,markdown) VALUES ('Leggi-M',?,'00G00001',?,?,'versione',2,'s','b',?,NULL)",
                (member, urn_hist, day, sha),
            )
        db.commit()

    out_db = tmp_path / "corpus.sqlite"
    snapshots.build_sqlite(snap, out_db, history_db=hist_db)
    with sqlite3.connect(out_db) as db:
        rows = dict(
            db.execute("SELECT document_urn || '#' || anchor, valid_from FROM articles").fetchall()
        )
    assert rows[f"{urn_hist}#art-1"] == "2000-01-15"
    assert rows[f"{urn_hist}#art-2"] == "2022-06-01"
    assert rows[f"{urn_eif}#art-1"] == "2023-04-01"

    artifacts = tmp_path / "artifacts"
    for name in ("manifest.json", "urn-index.json", "delta.json", "SOURCE_CONDITIONS.md"):
        (snap / name).write_text("{}")
    snapshots.build_artifacts(snap, artifacts, history_db=hist_db)
    with sqlite3.connect(artifacts / "corpus.sqlite") as db:
        assert dict(db.execute("SELECT document_urn || '#' || anchor, valid_from FROM articles")) == rows
    with zstandard.open(artifacts / "chunks.jsonl.zst", "rt") as stream:
        json_chunks = [json.loads(line) for line in stream]
    for chunks in (json_chunks, pq.read_table(artifacts / "chunks.parquet").to_pylist()):
        assert {c["document_urn"] + "#" + c["anchor"]: c["valid_from"] for c in chunks} == rows
        assert all(c["temporal_known"] is True for c in chunks)
    stage = tmp_path / "stage"
    configs = hf_publish.stage_hf(stage, snapshot=snap, normattiva_artifacts=artifacts)
    assert configs["normattiva"]["passages_with_known_start"] == 3
    assert pq.read_table(stage / "normattiva/chunks.parquet")["valid_from"].to_pylist() == [
        "2000-01-15", "2022-06-01", "2023-04-01",
    ]


@pytest.mark.parametrize("change", [
    {"reason": " "}, {"expires": "2999-02-30"}, {"expires": "never"},
    {"expected_value": True}, {"expected_value": [""]}, {"metric": None},
    {"collection": ""}, {"message": " "},
])
def test_malformed_quality_exception_blocks_publication(tmp_path, change):
    path = tmp_path / "exceptions.json"
    row = dict(metric="articles", collection="*", expected_value=1,
               reason="upstream correction", expires="2999-01-01")
    path.write_text(json.dumps([row | change]))
    with pytest.raises(QualityGateError, match="invalid quality exception"):
        validate_report(ConversionReport(), exceptions_path=path)


def test_constitution_requires_its_urn_even_when_editorial_code_matches(tmp_path):
    requirements = Path(__file__).parents[1] / "coverage-requirements.json"
    rows = json.loads(requirements.read_text())["required"]
    row, = [r for r in rows if r["codice_redazionale"] == "047U0001"]
    assert row["urn"] == "urn:nir:stato:costituzione"
    assert row["min_articles"] >= 139 and "required_anchors" not in row
    path = tmp_path / "coverage.json"
    path.write_text(json.dumps({"required": [row]}))
    report = ConversionReport()
    report.document_articles["atti/047U0001.md"] = 139
    report.document_urns["atti/047U0001.md"] = "urn:nir:stato:legge.costituzionale:1947-01-01;1"
    with pytest.raises(QualityGateError, match="required URN missing"):
        validate_required_coverage(report, path)
    report.document_urns["atti/047U0001-other.md"] = row["urn"]
    report.document_articles["atti/047U0001-other.md"] = 139
    assert validate_required_coverage(report, path) == []


def test_removed_files_exception_counts_paths_even_for_colliding_codes(tmp_path):
    report = ConversionReport(converted=1, urns=1, editorial_codes=1)
    report.hashes["atti/047U0001.md"] = "current"
    previous = {"files": {"atti/047U0001-123456789abc.md": "first", "atti/B.md": "second"}}
    path = tmp_path / "exceptions.json"
    row = dict(metric="removed_files", collection="*", expected_value=1,
               reason="retired duplicate", expires="2999-01-01")
    path.write_text(json.dumps([row]))
    with pytest.raises(QualityGateError, match="047U0001-123456789abc"):
        validate_report(report, previous, path)
    report.hashes["atti/B.md"] = "second"
    validate_report(report, previous, path)


def test_supplemental_coverage_uses_structural_minimums():
    from italia_corpus.supplemental import SOURCES

    requirements = Path(__file__).parents[1] / "coverage-requirements.json"
    rows = json.loads(requirements.read_text())["required"]
    minima = {source["code"]: int(source["min_articles"]) for source in SOURCES}
    for row in rows:
        code = row["codice_redazionale"]
        assert type(row["min_articles"]) is int
        assert row["min_articles"] >= minima.get(code, 1)
        # Keep the existing issue #3 checks for the two codes.
        if code not in {"030U1398", "042U0262"}:
            assert "required_anchors" not in row


def test_write_indexes_by_year_does_not_truncate_ignoto(tmp_path: Path) -> None:
    from italia_corpus.akn import AknFrontmatter

    report = ConversionReport()
    const_xml = tmp_path / "047U0001.xml"
    const_xml.write_text("<akomaNtoso/>", encoding="utf-8")
    def _fm(urn: str, code: str, data: str | None) -> AknFrontmatter:
        return AknFrontmatter(
            tipo="LEGGE", numero="1", data=data, titolo="Titolo", urn=urn,
            codice_redazionale=code, stato_atto="vigente", versione_data=None,
            entrata_in_vigore=None, abrogazione_data=None, fonte_versione="vigente",
        )

    cand_const = converter.Candidate(
        const_xml, "Fonti supplementari Normattiva", "V",
        _fm("urn:nir:stato:costituzione", "047U0001", None),
        None, 139, "const.xml",
    )
    cand_null = converter.Candidate(
        const_xml, "Fonti supplementari Normattiva", "V",
        _fm("urn:nir:stato:legge:null", "000G0001", "null"),
        None, 1, "null.xml",
    )
    cand_dated = converter.Candidate(
        const_xml, "Leggi", "V",
        _fm("urn:nir:stato:legge:2025-09-23;132", "25G00143", "2025-09-23"),
        None, 28, "2025.xml",
    )
    manifest = write_indexes(tmp_path, [cand_const, cand_null, cand_dated], report, 1, 1)
    assert manifest["by_year"] == {"2025": 1, "ignoto": 2}
    assert "igno" not in manifest["by_year"]


def test_publish_snapshot_wires_opendata_behind_env_flag(tmp_path: Path, monkeypatch) -> None:
    calls: list[tuple[set, set]] = []

    def fake_opendata(covered_v, covered_all, destination, coverage_date, **kwargs):
        calls.append((set(covered_v), set(covered_all)))
        return []

    monkeypatch.setattr(pipeline, "fetch_predefined_collections", lambda: [])
    monkeypatch.setattr(pipeline, "fetch_missing_sources", lambda *a, **kw: [])
    monkeypatch.setattr(pipeline, "fetch_opendata_missing", fake_opendata)
    def fake_render(canonical, snapshot, *a, **kw):
        snapshot.mkdir(parents=True, exist_ok=True)
        return {}

    monkeypatch.setattr(pipeline, "render_candidates", fake_render)
    monkeypatch.setattr(pipeline, "validate_report", lambda *a, **kw: None)
    monkeypatch.setattr(pipeline, "validate_required_coverage", lambda *a, **kw: [])
    monkeypatch.setattr(pipeline, "build_artifacts", lambda *a, **kw: [])
    monkeypatch.setattr(pipeline, "PUBLISH_TARGET", "local")

    monkeypatch.delenv("NORMATTIVA_OPENDATA_CATALOG", raising=False)
    pipeline.publish_normattiva_snapshot(str(tmp_path / "off"), None, dry_run=True)
    assert calls == []

    monkeypatch.setenv("NORMATTIVA_OPENDATA_CATALOG", "1")
    pipeline.publish_normattiva_snapshot(str(tmp_path / "on"), None, dry_run=True)
    assert len(calls) == 1


def test_opendata_collection_promotion_to_predefined_does_not_trigger_fallback_or_regression(
    tmp_path: Path,
) -> None:
    from italia_corpus.supplemental import OPENDATA_COLLECTION

    urn_promoted = "urn:nir:stato:legge:2025-09-23;132"
    urn_remaining = "urn:nir:stato:legge:1970-05-20;300"
    (tmp_path / "collections").mkdir()
    slug = "-".join(OPENDATA_COLLECTION.casefold().split())
    (tmp_path / "collections" / f"{slug}.json").write_text(
        json.dumps({"name": OPENDATA_COLLECTION, "urns": [urn_promoted, urn_remaining]}),
        encoding="utf-8",
    )
    published = {
        urn_promoted: {"path": "atti/25G00143.md"},
        urn_remaining: {"path": "atti/070U0300.md"},
    }
    previous = {
        "counts": {"acts": 2, "articles": 40, "internal_links": 0, "external_links": 0},
        "files": {"atti/25G00143.md": "a", "atti/070U0300.md": "b"},
        "by_collection": {
            OPENDATA_COLLECTION: {"xml_received": 2, "converted": 2, "articles": 40},
        },
    }
    # urn_promoted moved from OPENDATA_COLLECTION into Testi Unici.
    memberships = {
        "Testi Unici": {urn_promoted},
        OPENDATA_COLLECTION: {urn_remaining},
    }
    fallbacks, _ = pipeline._detect_collection_fallbacks(memberships, previous, tmp_path, published)
    assert fallbacks == []

    report = ConversionReport(converted=2, urns=2, editorial_codes=2, articles=40)
    report.hashes = {"atti/25G00143.md": "a", "atti/070U0300.md": "b"}
    report.collections = {
        "Testi Unici": {"xml_received": 1, "converted": 1, "articles": 20},
        OPENDATA_COLLECTION: {"xml_received": 1, "converted": 1, "articles": 20},
    }
    validate_report(report, previous)

    # Actually losing urn_remaining still fails both fallback detection and global quality gate.
    fallbacks_lost, _ = pipeline._detect_collection_fallbacks(
        {"Testi Unici": {urn_promoted}, OPENDATA_COLLECTION: set()}, previous, tmp_path, published,
    )
    assert fallbacks_lost == [OPENDATA_COLLECTION]


def test_select_canonical_ranks_predefined_above_opendata_same_format_but_keeps_v_over_o(
    tmp_path: Path,
) -> None:
    from italia_corpus.akn import AknFrontmatter
    from italia_corpus.supplemental import OPENDATA_COLLECTION

    xml = tmp_path / "dummy.xml"
    xml.write_text("<akomaNtoso/>", encoding="utf-8")

    def _fm(urn: str, code: str) -> AknFrontmatter:
        return AknFrontmatter(
            tipo="REGIO DECRETO", numero="6", data="1901-01-06", titolo="Titolo", urn=urn,
            codice_redazionale=code, stato_atto="vigente", versione_data=None,
            entrata_in_vigore=None, abrogazione_data=None, fonte_versione="vigente",
        )

    urn_same = "urn:nir:stato:regio.decreto:1901-01-06;6"
    urn_other = "urn:nir:stato:legge:1901-01-06;6"
    # Predefined Regi decreti (V) beats OpenData alias (V) even though 'c' < 'r'.
    cand_predef = converter.Candidate(xml, "Regi decreti", "V", _fm(urn_same, "0100006R"), None, 2, "a.xml")
    cand_od_alias = converter.Candidate(xml, OPENDATA_COLLECTION, "V", _fm(urn_same, "001U0006"), None, 2, "b.xml")
    cand_other = converter.Candidate(xml, "Regi decreti", "V", _fm(urn_other, "001U0006"), None, 2, "c.xml")

    # OpenData (V) still beats Abrogati (O) for an act only present in originale.
    urn_upgrade = "urn:nir:stato:legge:2025-09-23;132"
    cand_abrogati = converter.Candidate(
        xml, "Atti normativi abrogati (in originale)", "O", _fm(urn_upgrade, "25G00143"), None, 28, "d.xml",
    )
    cand_od_v = converter.Candidate(
        xml, OPENDATA_COLLECTION, "V", _fm(urn_upgrade, "25G00143"), None, 28, "e.xml",
    )

    existing_paths = {
        urn_same: "atti/0100006R.md",
        urn_other: "atti/001U0006.md",
        urn_upgrade: "atti/25G00143.md",
    }
    report = ConversionReport()
    selected = select_canonical(
        [cand_predef, cand_od_alias, cand_other, cand_abrogati, cand_od_v],
        report,
        existing_paths,
    )
    by_urn = {c.metadata.urn: c for c in selected}
    assert by_urn[urn_same].collection == "Regi decreti"
    assert by_urn[urn_same].repo_path == "atti/0100006R.md"
    assert by_urn[urn_other].repo_path == "atti/001U0006.md"
    assert by_urn[urn_upgrade].collection == OPENDATA_COLLECTION
    assert by_urn[urn_upgrade].source_format == "V"


def _write_doc(root: Path, rel_path: str, fonte_versione: str, body: str) -> str:
    content = (
        "---\n"
        'tipo: "DECRETO LEGISLATIVO"\n'
        f"fonte_versione: {fonte_versione}\n"
        "---\n"
        f"{body}\n"
    )
    target = root / rel_path
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(content, encoding="utf-8")
    return hashlib.sha256(content.encode("utf-8")).hexdigest()


def test_audit_upstream_internal_link_drops_allows_abrogated_vigente_acts(tmp_path: Path) -> None:
    from italia_corpus.snapshot import audit_upstream_internal_link_drops

    source_dir = tmp_path / "previous"
    snapshot = tmp_path / "snapshot"

    old_h1 = _write_doc(
        source_dir,
        "atti/005G0244.md",
        "vigente",
        '<a id="art-1" data-akn-name="article"></a>\n'
        "## Art. 1.\n\n"
        "Si applicano [art. 1](001.md#art-1), [art. 2](002.md#art-2), "
        "[art. 3](003.md#art-3) e [ext](https://www.normattiva.it/uri-res/N2Ls?urn:x).\n",
    )
    new_h1 = _write_doc(
        snapshot,
        "atti/005G0244.md",
        "vigente",
        '<a id="art-1" data-akn-name="article"></a>\n'
        "## Art. 1.\n\n"
        "((PROVVEDIMENTO ABROGATO DAL D.LGS. 15 DICEMBRE 2026, N. 231))\n",
    )
    # Second act loses 2 internal links from an amended paragraph while adding 1 new external link:
    # only min(2, (2+0)-(0+1)) = 1 is credited as pure link reduction.
    old_h2 = _write_doc(
        source_dir,
        "atti/17G00103.md",
        "vigente",
        '<a id="art-1" data-akn-name="article"></a>\n'
        "## Art. 1.\n\n"
        "Testo vigente con [rif 1](010.md) e [rif 2](011.md).\n",
    )
    new_h2 = _write_doc(
        snapshot,
        "atti/17G00103.md",
        "vigente",
        '<a id="art-1" data-akn-name="article"></a>\n'
        "## Art. 1.\n\n"
        "((ARTICOLO ABROGATO DAL [D.LGS. 231/2026](https://www.normattiva.it/uri-res/N2Ls?urn:y)))\n",
    )

    previous = {
        "counts": {
            "acts": 2,
            "articles": 2,
            "internal_links": 100,
            "external_links": 10,
            "unresolved_links": 0,
        },
        "files": {"atti/005G0244.md": old_h1, "atti/17G00103.md": old_h2},
    }
    report = ConversionReport(
        xml_received=2,
        converted=2,
        urns=2,
        editorial_codes=2,
        articles=2,
        internal_links=96,
        external_links=10,
        unresolved_links=0,
    )
    report.hashes = {"atti/005G0244.md": new_h1, "atti/17G00103.md": new_h2}
    report.document_links = {
        "atti/005G0244.md": (0, 0, 0),
        "atti/17G00103.md": (0, 1, 0),
    }

    drops = audit_upstream_internal_link_drops(source_dir, snapshot, report, previous)
    assert drops == {"atti/005G0244.md": 3, "atti/17G00103.md": 1}

    report.verified_internal_link_drops = drops
    validate_report(report, previous)

    # Even 1 extra unexplained internal link drop beyond the verified 4 still fails closed.
    report.internal_links = 95
    with pytest.raises(QualityGateError, match="internal_links regressed from 100 to 95"):
        validate_report(report, previous)

    # Verified drops also credit gross internal growth when genuine external links grow (2026-12-24 pattern).
    report_ext = ConversionReport(
        xml_received=2,
        converted=2,
        urns=2,
        editorial_codes=2,
        articles=2,
        internal_links=101,
        external_links=15,
        unresolved_links=0,
    )
    report_ext.hashes = report.hashes
    report_ext.verified_internal_link_drops = {"atti/18G00076.md": 15, "atti/23G00159.md": 11}
    validate_report(report_ext, previous)


def test_audit_upstream_internal_link_drops_rejects_regressions(tmp_path: Path) -> None:
    from italia_corpus.snapshot import (
        MAX_VERIFIED_INTERNAL_LINK_DROP_DOCS,
        audit_upstream_internal_link_drops,
    )

    source_dir = tmp_path / "previous"
    snapshot = tmp_path / "snapshot"

    # 1. Internal-to-external downgrade (total links unchanged -> 0 verified drop).
    old_h_ext = _write_doc(source_dir, "atti/EXT.md", "vigente", "Vedi [art. 1](001.md) ora.")
    new_h_ext = _write_doc(
        snapshot, "atti/EXT.md", "vigente",
        "Vedi [art. 1](https://www.normattiva.it/uri-res/N2Ls?urn:a) modificato.",
    )
    # 2. Link stripped from unchanged prose (same plain text).
    old_h_strip = _write_doc(
        source_dir, "atti/STRIP.md", "vigente",
        "Riga invariata con [art. 1](001.md).\nRiga rimossa con [art. 2](002.md).",
    )
    new_h_strip = _write_doc(
        snapshot, "atti/STRIP.md", "vigente",
        "Riga invariata con art. 1.\nRiga nuova senza link.",
    )
    # 3. Format downgrade (originale -> vigente).
    old_h_fmt = _write_doc(source_dir, "atti/FMT.md", "originale", "Vecchio [art. 1](001.md).")
    new_h_fmt = _write_doc(snapshot, "atti/FMT.md", "vigente", "((ABROGATO))")
    # 4. Unresolved link present.
    old_h_unres = _write_doc(source_dir, "atti/UNRES.md", "vigente", "Vecchio [art. 1](001.md).")
    new_h_unres = _write_doc(snapshot, "atti/UNRES.md", "vigente", "((ABROGATO))")

    previous = {
        "counts": {"acts": 4, "articles": 4, "internal_links": 100, "external_links": 0},
        "files": {
            "atti/EXT.md": old_h_ext,
            "atti/STRIP.md": old_h_strip,
            "atti/FMT.md": old_h_fmt,
            "atti/UNRES.md": old_h_unres,
        },
    }
    report = ConversionReport(
        xml_received=4, converted=4, urns=4, editorial_codes=4, articles=4,
        internal_links=95, external_links=1, unresolved_links=0,
    )
    report.hashes = {
        "atti/EXT.md": new_h_ext,
        "atti/STRIP.md": new_h_strip,
        "atti/FMT.md": new_h_fmt,
        "atti/UNRES.md": new_h_unres,
    }
    report.document_links = {
        "atti/EXT.md": (0, 1, 0),
        "atti/STRIP.md": (0, 0, 0),
        "atti/FMT.md": (0, 0, 0),
        "atti/UNRES.md": (0, 0, 1),
    }
    assert audit_upstream_internal_link_drops(source_dir, snapshot, report, previous) == {}

    # Unresolved link growth fails closed directly in validate_report.
    report_unres = ConversionReport(
        xml_received=4, converted=4, urns=4, editorial_codes=4, articles=4,
        internal_links=100, external_links=0, unresolved_links=1,
    )
    report_unres.hashes = report.hashes
    with pytest.raises(QualityGateError, match="unresolved_links increased from 0 to 1"):
        validate_report(report_unres, previous)

    # Blast-radius ratio cap (> 1% of prior_internal) fails closed even if drops were verified.
    large_previous = {
        "counts": {"acts": 1000, "articles": 5000, "internal_links": 100_000, "external_links": 0},
    }
    report_ratio = ConversionReport(
        xml_received=1000, converted=1000, urns=1000, editorial_codes=1000, articles=5000,
        internal_links=98_500, external_links=0,
    )
    report_ratio.verified_internal_link_drops = {"atti/BIG.md": 1500}
    with pytest.raises(QualityGateError, match="internal_links regressed from 100000 to 98500"):
        validate_report(report_ratio, large_previous)

    # Blast-radius document count cap (> MAX_VERIFIED_INTERNAL_LINK_DROP_DOCS) fails closed.
    report_docs = ConversionReport(
        xml_received=1000, converted=1000, urns=1000, editorial_codes=1000, articles=5000,
        internal_links=99_700, external_links=0,
    )
    report_docs.verified_internal_link_drops = {
        f"atti/DOC{i}.md": 1 for i in range(MAX_VERIFIED_INTERNAL_LINK_DROP_DOCS + 1)
    }
    with pytest.raises(QualityGateError, match="internal_links regressed from 100000 to 99700"):
        validate_report(report_docs, large_previous)

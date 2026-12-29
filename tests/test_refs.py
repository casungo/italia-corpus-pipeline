from __future__ import annotations

import json
import sqlite3
from pathlib import Path

from italia_corpus.refs import (
    RefContext,
    classify_malformed_urn,
    diagnose_external_urns,
    load_eurlex_urn_targets,
    resolve_ref,
)


def test_resolve_ref_supports_external_eurlex_urls_without_relative_path_mangling(tmp_path: Path):
    db_path = tmp_path / "archive.sqlite"
    with sqlite3.connect(db_path) as db:
        db.execute(
            "CREATE TABLE acts (celex TEXT PRIMARY KEY, status TEXT NOT NULL, record TEXT)"
        )
        db.execute(
            "INSERT INTO acts(celex, status, record) VALUES (?, 'complete', ?)",
            (
                "32016R0679",
                json.dumps({"celex": "32016R0679", "urn": "urn:eurlex:celex:32016R0679"}),
            ),
        )
        db.execute(
            "INSERT INTO acts(celex, status, record) VALUES (?, 'non_textual', NULL)",
            ("32004L0041",),
        )
        db.commit()

    targets = load_eurlex_urn_targets(tmp_path)
    assert targets == {
        "urn:eurlex:celex:32016R0679": (
            "https://eur-lex.europa.eu/legal-content/IT/TXT/?uri=CELEX:32016R0679"
        )
    }

    ctx = RefContext(
        urn_index={
            "urn:nir:stato:legge:1990-08-07;241": "atti/1990-08-07-l-241.md",
            **targets,
        },
        source_repo_path="atti/2020-01-01-d-1.md",
    )

    eu_link, eu_kind = resolve_ref("urn:nir:eu:regolamento.ue:2016;679#art6", "GDPR", ctx, with_kind=True)
    assert eu_kind == "external"
    assert eu_link == (
        "[GDPR](https://eur-lex.europa.eu/legal-content/IT/TXT/?uri=CELEX:32016R0679#art6)"
    )

    internal_link, internal_kind = resolve_ref(
        "urn:nir:stato:legge:1990-08-07;241#art_1", "L. 241/1990", ctx, with_kind=True
    )
    assert internal_kind == "internal"
    assert internal_link == "[L. 241/1990](1990-08-07-l-241.md#art-1)"


def test_classify_and_diagnose_malformed_external_urns():
    assert classify_malformed_urn("urn:nir:stato:legge:1990-08-07;241") is None
    assert classify_malformed_urn("urn:nir:eu:regolamento:2016;679") is None
    assert classify_malformed_urn("urn:nir::regolamento:2006-03-15;1") == "double_colon"
    assert classify_malformed_urn("urn:nir:::2009-07-13;73") == "double_colon"
    assert classify_malformed_urn("urn:nir:ministero.:decreto:1992-02-02;284") == "incomplete_ministero"
    assert classify_malformed_urn("urn:nir:regione.:legge:1998-11-03;52") == "incomplete_regione"
    assert classify_malformed_urn("urn:nir:consiglio.comune.:delibera:1946-06-20;5") == "incomplete_authority"
    assert classify_malformed_urn("urn:nir:camera.commercio:delibera:1947-10-11;108") == "unqualified_delibera"
    assert classify_malformed_urn("urn:nir:agenzia.italia.digitale:regolamento:2024;1689") == "unqualified_regolamento"

    report = diagnose_external_urns([
        "urn:nir:eu:direttiva.ue:2014;24#art1",
        "urn:nir:stato:legge:1990-08-07;241",
        "urn:nir::regolamento:2006-03-15;1",
        "urn:nir:ministero.:decreto:1992-02-02;284",
        "urn:nir:regione.:legge:1998-11-03;52",
    ])
    assert report["total"] == 5
    assert report["eu_resolvable"] == 1
    assert report["malformed_total"] == 3
    assert report["by_category"] == {
        "double_colon": 1,
        "incomplete_ministero": 1,
        "incomplete_regione": 1,
    }

from dataclasses import replace
from datetime import date, datetime, time
import hashlib
import json
import sqlite3
import subprocess
import zlib
from pathlib import Path
from zipfile import ZipFile

import pytest

from italia_corpus import history_sync as sync
from italia_corpus import normattiva_pipeline as pipeline
from italia_corpus.history_review import (
    INVENTORY_EXCEPTIONS,
    OVERLAP_EXCEPTIONS,
    REVIEWED_EXCEPTIONS,
    CatalogException,
    InventoryException,
    OverlapException,
    overlap_digest,
)
from italia_corpus.snapshot import QualityGateError
from test_history import archives, CUTOFF


def inputs(root):
    return {"Codici": {k: root / f"sources/Codici-{k}.zip" for k in "MOV"}}


def git(root, *args):
    return subprocess.check_output(["git", *args], cwd=root / "history.git", text=True).strip()


def rewrite(path, change):
    with ZipFile(path) as old:
        rows = [(name, old.read(name)) for name in old.namelist()]
    with ZipFile(path, "w") as new:
        for name, xml in rows:
            new.writestr(name, change(name, xml))


def test_bootstrap_pause_resume_and_retry(tmp_path, monkeypatch):
    archives(tmp_path)
    files = inputs(tmp_path)
    first = sync.sync_history(tmp_path, date(1970, 1, 1), archives=files)
    assert first["changes"] == first["acts"] == 1
    assert first["next_due"] == "1970-01-02"
    assert "Testo 2" in git(tmp_path, "show", "HEAD:atti/060A0001.md")
    monkeypatch.setattr(sync, "_index_members", lambda *_: pytest.fail("unchanged archive"))
    plan = sync.sync_history(tmp_path, CUTOFF, archives=files, dry_run=True)
    assert plan["added"] == 4 and git(tmp_path, "rev-parse", "HEAD") == first["head"]
    original = sync.git

    def interrupt(args, *a, **kw):
        if args[:2] == ["update-ref", sync.REF]:
            raise InterruptedError
        return original(args, *a, **kw)

    monkeypatch.setattr(sync, "git", interrupt)
    with pytest.raises(InterruptedError):
        sync.sync_history(tmp_path, CUTOFF, archives=files)
    assert git(tmp_path, "rev-parse", "HEAD") == first["head"]
    monkeypatch.setattr(sync, "git", original)
    result = sync.sync_history(tmp_path, CUTOFF, archives=files)
    assert result["added"] == 4 and result["future_versions"] == 2
    assert result["next_due"] == "2027-01-01"
    assert git(tmp_path, "log", "--reverse", "--format=%as").splitlines() == [
        "1970-01-01",
        "1970-01-02",
        "1990-08-18",
        "2020-01-01",
    ]
    assert git(tmp_path, "rev-parse", "HEAD~3") == first["head"]
    assert sync.sync_history(tmp_path, CUTOFF, archives=files)["added"] == 0
    git(tmp_path, "fsck", "--strict")


def test_changed_archive_conflict_preserves_head(tmp_path, monkeypatch):
    archives(tmp_path)
    files = inputs(tmp_path)
    first = sync.sync_history(tmp_path, CUTOFF, archives=files)
    rendered = []
    original = sync._index_members

    def track(db, pool, path, identities, **kwargs):
        rendered.append(path.stem)
        original(db, pool, path, identities, **kwargs)

    monkeypatch.setattr(sync, "_index_members", track)
    rewrite(files["Codici"]["M"], lambda name, xml: xml.replace(b"Testo 3", b"Correzione"))
    with pytest.raises(QualityGateError, match="Previously verified"):
        sync.sync_history(tmp_path, CUTOFF, archives=files)
    assert rendered == ["Codici-M"]
    assert git(tmp_path, "rev-parse", "HEAD") == first["head"]
    assert "1970-01-02" in json.loads((tmp_path / "failure.json").read_text())["reason"]


def test_original_only_and_time(tmp_path):
    archives(tmp_path)
    path = inputs(tmp_path)["Codici"]["O"]
    rewrite(path, lambda _, xml: xml.replace(b'1990-08-18"', b'1990-08-18T08:13:11Z"'))
    result = sync.sync_history(tmp_path, CUTOFF, archives={"Codici": {"O": path}})
    assert result["changes"] == 1
    assert result["collections"]["Codici"]["excluded_baseline"] == ["060A0001"]
    assert git(tmp_path, "log", "-1", "--format=%aI") == "1990-08-18T10:13:11+02:00"
    assert "pubblicazione" in git(tmp_path, "log", "-1", "--format=%B")


@pytest.mark.parametrize("change", ["shortfall", "min_found", "expired", "truncated", "missing", "extra"])
def test_catalog_review_requires_exact_shortfall_and_complete_index(tmp_path, monkeypatch, change):
    archives(tmp_path)
    path = inputs(tmp_path)["Codici"]["O"]
    files = {"Codici": {"O": path}}
    probe = {"numero_atti": 3, "etag": "edition", "length": path.stat().st_size}
    fingerprints = {"Codici-O": probe}
    monkeypatch.setattr(sync, "_discover", lambda *_: (files, fingerprints))

    def review(expires):
        monkeypatch.setitem(
            sync.CATALOG_EXCEPTIONS, ("Codici", "O"),
            CatalogException(1, 2, expires, "One catalog entry has no XML."),
        )

    with pytest.raises(QualityGateError, match="expected 3 acts, found 2"):
        sync.sync_history(tmp_path, CUTOFF)
    review(date.max)
    first = sync.sync_history(tmp_path, CUTOFF)
    assert first["catalog_exceptions"]["Codici-O"]["shortfall"] == 1
    assert first["catalog_exceptions"]["Codici-O"]["found"] == 2
    assert sync.sync_history(tmp_path, CUTOFF)["added"] == 0
    # A refreshed edition may re-serve the same acts in different archive bytes.
    with ZipFile(path, "a") as source:
        source.comment = b"Different archive bytes without changing the members"
    assert sync.sync_history(tmp_path, CUTOFF)["added"] == 0
    # A second edition without the comment passes as well; the scenarios below
    # mutate this comment-free archive.
    rewrite(path, lambda _, xml: xml)
    assert sync.sync_history(tmp_path, CUTOFF)["added"] == 0

    message = "expected 3 acts, found 2"
    if change == "shortfall":
        probe["numero_atti"] = 4
        message = "expected 4 acts, found 2"
    elif change == "min_found":
        # Same shortfall as the audited review, but found dropped below its floor.
        probe["numero_atti"] = 2
        with ZipFile(path) as old:
            members = [(name, old.read(name)) for name in old.namelist()]
        with ZipFile(path, "w") as new:
            for name, xml in members:
                if "090A0002" not in name:
                    new.writestr(name, xml)
        message = "expected 2 acts, found 1"
    elif change == "expired":
        review(date.min)
    elif change == "truncated":
        path.write_bytes(path.read_bytes()[:-32])
        message = "invalid ZIP archive"
    else:
        message = "indexed members differ from the ZIP"
        with sqlite3.connect(tmp_path / "history.sqlite") as db:
            if change == "missing":
                db.execute("DELETE FROM versions WHERE code='090A0002'")
            else:
                db.execute(
                    "UPDATE versions SET member='unexpected.xml' WHERE code='090A0002'"
                )
    with pytest.raises(QualityGateError, match=message):
        sync.sync_history(tmp_path, CUTOFF)
    assert git(tmp_path, "rev-parse", "HEAD") == first["head"]


@pytest.fixture
def inventory_review(tmp_path, monkeypatch):
    collection = "Inventario di prova"
    key = sync._key(collection)
    paths = {kind: tmp_path / f"{key}-{kind}.zip" for kind in "MOV"}
    template = (Path(__file__).parent / "fixtures/first_version.akn").read_text()
    urn = "urn:nir:stato:legge:1990-08-07;241"
    publication = "1990-08-18"
    memberships = {
        "M": ("090G0001", "090G0002", "090G0003"),
        "O": ("090G0001", "090G0003", "090G0004"),
        "V": ("090G0001", "090G0002", "090G0004", "090G0005"),
    }
    for kind, codes in memberships.items():
        with ZipFile(paths[kind], "w") as archive:
            for code in codes:
                edition = "VIGENZA_2025-01-01" if kind == "V" else "ORIGINALE"
                archive.writestr(
                    f"{publication}_{code}_{edition}_V0.xml", template.replace("090G0294", code)
                )
    fingerprints = {
        f"{key}-{kind}": {"etag": "audited", "length": path.stat().st_size}
        for kind, path in paths.items()
    }
    monkeypatch.setattr(sync, "_discover", lambda *_: ({collection: paths}, fingerprints))

    def fingerprint(*codes):
        identities = [[urn, code, publication] for code in codes]
        data = json.dumps(identities, separators=(",", ":")).encode()
        return len(codes), hashlib.sha256(data).hexdigest()

    diff = {
        "O": {"missing": fingerprint("090G0002"), "extra": fingerprint("090G0004")},
        "V": {"missing": fingerprint("090G0003"), "extra": fingerprint("090G0004", "090G0005")},
    }
    review = InventoryException(
        "MOV", diff, date.max, "Reviewed incomplete and overlapping exports.",
    )
    return collection, paths, review, (urn, "090G0005", publication)


def test_inventory_review_preserves_dated_acts_and_reports_v_only(
    tmp_path, monkeypatch, inventory_review,
):
    collection, _, review, v_only = inventory_review
    with pytest.raises(QualityGateError, match="O: 1 missing, 1 extra; V: 1 missing, 2 extra"):
        sync.sync_history(tmp_path, CUTOFF)
    assert not (tmp_path / "state.json").exists()

    monkeypatch.setitem(INVENTORY_EXCEPTIONS, collection, review)
    result = sync.sync_history(tmp_path, CUTOFF)
    details = result["collections"][collection]
    assert details["inventory_exception"] == {
        "formats": "MOV",
        "differences": {
            "O": {
                "missing": 1, "extra": 1,
                "missing_sha256": review.differences["O"]["missing"][1],
                "extra_sha256": review.differences["O"]["extra"][1],
            },
            "V": {
                "missing": 1, "extra": 2,
                "missing_sha256": review.differences["V"]["missing"][1],
                "extra_sha256": review.differences["V"]["extra"][1],
            },
        },
        "reason": review.reason,
        "expires": review.expires.isoformat(),
        "excluded_v_only": [v_only],
    }
    assert result["review_expires"] == review.expires.isoformat()
    acts = details["acts"]
    assert set(acts) == {"090G0001", "090G0002", "090G0003", "090G0004"}
    assert acts["090G0002"]["original_match"] is None
    assert acts["090G0002"]["original_source"] == "M"
    assert acts["090G0002"]["current_match"] is True
    assert acts["090G0003"]["original_match"] is True
    assert acts["090G0003"]["current_match"] is None
    assert acts["090G0004"]["original_source"] == "O"
    assert acts["090G0004"]["current_match"] is True
    assert git(tmp_path, "ls-tree", "-r", "--name-only", "HEAD").splitlines() == [
        f"atti/{code}.md" for code in sorted(acts)
    ]
    assert sync.sync_history(tmp_path, CUTOFF)["added"] == 0


@pytest.mark.parametrize("change", ["count", "identity", "expired"])
def test_inventory_review_is_rechecked_after_success(tmp_path, monkeypatch, inventory_review, change):
    collection, _, review, _ = inventory_review
    key = sync._key(collection)
    monkeypatch.setitem(INVENTORY_EXCEPTIONS, collection, review)
    first = sync.sync_history(tmp_path, CUTOFF)

    if change == "expired":
        monkeypatch.setitem(INVENTORY_EXCEPTIONS, collection, replace(review, expires=date.min))
    else:
        # A count change or a same-count identity substitution in the current
        # export both leave the audited difference sets behind.
        code = "090G0001" if change == "count" else "090G0005"
        with sqlite3.connect(tmp_path / "history.sqlite") as db:
            db.execute(
                "UPDATE versions SET code='090G0099' WHERE archive=? AND code=?",
                (key + "-V", code),
            )
    with pytest.raises(QualityGateError, match="Different act inventories.*unexpired review"):
        sync.sync_history(tmp_path, CUTOFF)
    assert git(tmp_path, "rev-parse", "HEAD") == first["head"]


def test_inventory_review_survives_new_symmetric_act(tmp_path, monkeypatch, inventory_review):
    collection, paths, review, _ = inventory_review
    monkeypatch.setitem(INVENTORY_EXCEPTIONS, collection, review)
    first = sync.sync_history(tmp_path, CUTOFF)
    template = (Path(__file__).parent / "fixtures/first_version.akn").read_text()
    publication = "1990-08-18"
    for kind, path in paths.items():
        edition = "VIGENZA_2025-01-01" if kind == "V" else "ORIGINALE"
        with ZipFile(path, "a") as archive:
            archive.writestr(
                f"{publication}_090G0006_{edition}_V0.xml",
                template.replace("090G0294", "090G0006"),
            )
    fingerprints = {
        f"{sync._key(collection)}-{kind}": {"etag": "edition-2", "length": path.stat().st_size}
        for kind, path in paths.items()
    }
    monkeypatch.setattr(sync, "_discover", lambda *_: ({collection: paths}, fingerprints))
    result = sync.sync_history(tmp_path, CUTOFF)
    exception = result["collections"][collection]["inventory_exception"]
    assert exception["differences"] == first["collections"][collection][
        "inventory_exception"
    ]["differences"]
    assert "atti/090G0006.md" in git(tmp_path, "ls-tree", "-r", "--name-only", "HEAD")
    assert result["added"] == 1
    assert sync.sync_history(tmp_path, CUTOFF)["added"] == 0


def test_inventory_review_keeps_current_timeline_coverage(tmp_path, monkeypatch, inventory_review):
    collection, _, review, _ = inventory_review
    key = sync._key(collection)
    monkeypatch.setitem(INVENTORY_EXCEPTIONS, collection, review)
    first = sync.sync_history(tmp_path, CUTOFF)
    with sqlite3.connect(tmp_path / "history.sqlite") as db:
        db.execute(
            "UPDATE versions SET day='2027-01-01' WHERE archive=? AND code='090G0002'",
            (key + "-M",),
        )
    with pytest.raises(QualityGateError, match="Missing current acts in the timeline"):
        sync.sync_history(tmp_path, CUTOFF)
    assert git(tmp_path, "rev-parse", "HEAD") == first["head"]


def test_inventory_review_requires_matching_o_and_v_text(tmp_path, monkeypatch, inventory_review):
    collection, paths, review, _ = inventory_review
    rewrite(
        paths["V"],
        lambda name, raw: raw.replace(b"Testo iniziale", b"Correzione non datata")
        if "090G0004" in name else raw,
    )
    monkeypatch.setitem(INVENTORY_EXCEPTIONS, collection, review)
    with pytest.raises(QualityGateError, match="090G0004: missing dated versions between O and V"):
        sync.sync_history(tmp_path, CUTOFF)
    assert not (tmp_path / "state.json").exists()


def rewrite_original(files, code, change):
    rewrite(files["Codici"]["O"], lambda n, xml: change(xml) if f"_{code}_" in n else xml)


def test_original_with_equivalent_rendition_is_accepted(tmp_path):
    from italia_corpus.history import _original_reconciles

    assert _original_reconciles("Art. 1\n\nTesto  iniziale.\n", "art. 1\ntesto iniziale.\n")
    assert not _original_reconciles("Testo iniziale.\n", "Testo sostituito.\n")
    archives(tmp_path)
    files = inputs(tmp_path)
    rewrite_original(
        files, "090A0002", lambda xml: xml.replace(b"<p>Testo iniziale.</p>", b"<p>Testo  \niniziale.</p>")
    )
    result = sync.sync_history(tmp_path, CUTOFF, archives=files)
    act = result["collections"]["Codici"]["acts"]["090A0002"]
    assert act["original_match"] is False and act["original_source"] == "O"
    assert "Testo  \niniziale." in git(tmp_path, "show", "HEAD~1:atti/090A0002.md")


def test_original_with_promulgation_envelope_is_accepted(tmp_path):
    archives(tmp_path)
    files = inputs(tmp_path)
    envelope = (
        b"<body><p>IL PRESIDENTE DELLA REPUBBLICA</p>"
        b"<p>Visti gli articoli 76 e 87 della Costituzione;</p><p>E M A N A</p>"
    )
    rewrite_original(files, "090A0002", lambda xml: xml.replace(b"<body>", envelope))
    result = sync.sync_history(tmp_path, CUTOFF, archives=files)
    act = result["collections"]["Codici"]["acts"]["090A0002"]
    assert act["original_match"] is False and act["original_source"] == "O"
    assert "IL PRESIDENTE DELLA REPUBBLICA" in git(tmp_path, "show", "HEAD~1:atti/090A0002.md")


def test_original_missing_initial_text_fails(tmp_path):
    archives(tmp_path)
    files = inputs(tmp_path)
    rewrite_original(files, "090A0002", lambda xml: xml.replace(b"Testo iniziale", b"Altro testo"))
    # Also the absent-exception path: no reviewed entry covers this pair, so
    # the reconciliation fails closed.
    with pytest.raises(
        QualityGateError,
        match=r"Original text mismatch for 090A0002 \(urn:nir:stato:legge:1990-08-07;241\)",
    ):
        sync.sync_history(tmp_path, CUTOFF, archives=files)


@pytest.mark.parametrize("lines,accepted", [(25, True), (26, False)])
def test_original_envelope_cap(tmp_path, lines, accepted):
    archives(tmp_path)
    files = inputs(tmp_path)
    envelope = b"<body>" + b"".join(b"<p>Riga di busta %d</p>" % i for i in range(lines))
    rewrite_original(files, "090A0002", lambda xml: xml.replace(b"<body>", envelope))
    if accepted:
        result = sync.sync_history(tmp_path, CUTOFF, archives=files)
        act = result["collections"]["Codici"]["acts"]["090A0002"]
        assert act["original_source"] == "O"
    else:
        with pytest.raises(QualityGateError, match="Original text mismatch for 090A0002"):
            sync.sync_history(tmp_path, CUTOFF, archives=files)


def test_original_heading_rubric_is_accepted(tmp_path):
    from italia_corpus.history import _original_reconciles, _rendition

    rubric = "### Art. 2. — Principi generali del diritto tributario nazionale\n"
    split = "### Art. 2.\nPrincipi generali\ndel diritto tributario nazionale\n"
    assert _rendition(rubric) == _rendition(split)
    # The rubric split breaks the line rule; the block fallback accepts it,
    # with the envelope still capped.
    assert _original_reconciles("IL PRESIDENTE DELLA REPUBBLICA\n" + split, rubric)
    assert not _original_reconciles(
        "### Art. 2. — Altri principi\nCorpo\n", "### Art. 2.\nCorpo\n"
    )
    assert not _original_reconciles(
        "Seconda riga.\nPrima riga.\n", "Prima riga.\nSeconda riga.\n"
    )


def test_original_glue_budget(tmp_path):
    from italia_corpus.history import _original_reconciles

    assert _original_reconciles("68.Testo del comma.\n", "Testo del comma.\n")
    assert _original_reconciles(
        "".join(f"<p>{i % 10}. Riga {i}.</p>\n" for i in range(30)),
        "".join(f"<p>Riga {i}.</p>\n" for i in range(30)),
    )
    # Inserted runs in the middle of the text are glue: short runs only, and
    # the promulgation envelope may only sit at the edges of the text.
    assert not _original_reconciles("TestoxxxxxxxxxAltro\n", "TestoAltro\n")
    assert not _original_reconciles("Testo" + "x" * 600 + "Altro\n", "TestoAltro\n")
    assert not _original_reconciles("x" * 5000 + "Testo\n", "Testo\n")


def rewrite_initial(files, code, change):
    rewrite(
        files["Codici"]["M"],
        lambda n, xml: change(xml) if f"_{code}_" in n and "ORIGINALE" in n else xml,
    )


def test_original_missing_article_is_not_subsequence(tmp_path):
    archives(tmp_path)
    files = inputs(tmp_path)
    article = (
        b'<article eId="art_2"><num>Art. 2</num>'
        b"<paragraph><content><p>Articolo aggiuntivo.</p></content></paragraph></article>"
    )
    rewrite_initial(
        files, "090A0002", lambda xml: xml.replace(b"</article></body>", b"</article>" + article + b"</body>")
    )
    # The added initial-text lines are missing from the fac-simile: neither the
    # line rule nor the block fallback may accept them.
    with pytest.raises(QualityGateError, match="Original text mismatch for 090A0002"):
        sync.sync_history(tmp_path, CUTOFF, archives=files)


def test_original_reordered_lines_fail(tmp_path):
    archives(tmp_path)
    files = inputs(tmp_path)
    rewrite_original(
        files,
        "090A0002",
        lambda xml: xml.replace(b"<body>", b"<body><p>Prima riga.</p><p>Seconda riga.</p>"),
    )
    rewrite_initial(
        files,
        "090A0002",
        lambda xml: xml.replace(b"<body>", b"<body><p>Seconda riga.</p><p>Prima riga.</p>"),
    )
    with pytest.raises(QualityGateError, match="Original text mismatch for 090A0002"):
        sync.sync_history(tmp_path, CUTOFF, archives=files)


def test_original_graphic_attachment_is_accepted(tmp_path):
    from italia_corpus.history import _original_reconciles

    marker = "L'allegato A \u00e8 riprodotto in formato grafico.\n"
    attachment = "".join(f"Riga {i} dell'allegato reso come testo.\n" for i in range(60))
    facsimile = "Testo iniziale.\n" + marker
    # The multivigente export renders the attachment as text: the containment
    # inverts and the fac-simile lines must all appear in it, in order.
    assert _original_reconciles(facsimile, "Testo iniziale.\n" + attachment) == "allegato_grafico"
    # Without the marker the same multivigente surplus is substantive: refused.
    assert _original_reconciles("Testo iniziale.\n", "Testo iniziale.\n" + attachment) is None
    # A fac-simile line missing from the multivigente text still fails.
    assert (
        _original_reconciles(
            facsimile.replace("Testo iniziale.", "Testo sostituito."),
            "Testo iniziale.\n" + attachment,
        )
        is None
    )
    archives(tmp_path)
    files = inputs(tmp_path)
    rewrite_original(
        files,
        "090A0002",
        lambda xml: xml.replace(
            b"<p>Testo iniziale.</p>",
            b"<p>Testo iniziale.</p><p>Allegato A: in formato grafico.</p>",
        ),
    )
    rewrite_initial(
        files,
        "090A0002",
        lambda xml: xml.replace(
            b"<p>Testo iniziale.</p>",
            b"<p>Testo iniziale.</p><p>Allegato A: in formato grafico.</p>"
            b"<p>Riga dell'allegato reso come testo.</p>",
        ),
    )
    result = sync.sync_history(tmp_path, CUTOFF, archives=files)
    act = result["collections"]["Codici"]["acts"]["090A0002"]
    assert act["original_match"] is False and act["original_source"] == "O"
    assert act["reconciliation"] == "allegato_grafico"
    assert "in formato grafico" in git(tmp_path, "show", "HEAD~1:atti/090A0002.md")


def test_original_without_graphic_marker_fails(tmp_path):
    archives(tmp_path)
    files = inputs(tmp_path)
    rewrite_initial(
        files,
        "090A0002",
        lambda xml: xml.replace(
            b"<p>Testo iniziale.</p>",
            b"<p>Testo iniziale.</p><p>Riga dell'allegato reso come testo.</p>",
        ),
    )
    # The attachment appears only in the multivigente text and the fac-simile
    # does not announce it: without the marker this is substantive.
    with pytest.raises(QualityGateError, match="Original text mismatch for 090A0002"):
        sync.sync_history(tmp_path, CUTOFF, archives=files)


def test_original_decorative_lines_are_dropped():
    from italia_corpus.history import _original_reconciles, _rendition

    assert _rendition("---->\nTesto iniziale.\n<----\n") == _rendition("Testo iniziale.\n")
    assert _original_reconciles("Testo iniziale.\n----\n---->\n", "Testo iniziale.\n")
    # Decorative ruling around real text is not itself decorative: a replaced
    # word still fails.
    assert not _original_reconciles("Testo ----> sostituito.\n", "Testo iniziale.\n")


def test_original_table_borders_are_stripped():
    from italia_corpus.history import _original_reconciles, _rendition_line

    assert _rendition_line("| Riga | tabella |") == "RIGA|TABELLA"
    assert _original_reconciles("+-----+-----+\n| uno | due |\n+-----+-----+\n", "uno | due\n")
    # The borders are presentation: a different cell still fails.
    assert not _original_reconciles("| uno | due |\n", "| uno | tre |\n")


def test_original_reviewed_exception_is_accepted(tmp_path, monkeypatch):
    import hashlib

    from italia_corpus import history_review

    archives(tmp_path)
    files = inputs(tmp_path)
    rewrite_original(
        files, "090A0002", lambda xml: xml.replace(b"Testo iniziale", b"Testo sostituito")
    )
    with ZipFile(files["Codici"]["O"]) as o_zip:
        o_member = next(n for n in o_zip.namelist() if "_090A0002_" in n)
        o_sha = hashlib.sha256(o_zip.read(o_member)).hexdigest()
    with ZipFile(files["Codici"]["M"]) as m_zip:
        m_member = next(n for n in m_zip.namelist() if "_090A0002_" in n and "ORIGINALE" in n)
        m_sha = hashlib.sha256(m_zip.read(m_member)).hexdigest()
    monkeypatch.setattr(
        history_review,
        "REVIEWED_EXCEPTIONS",
        {
            **history_review.REVIEWED_EXCEPTIONS,
            (o_sha, m_sha): {"code": "090A0002", "reason": "prova", "expires": "2099-01-01"},
        },
    )
    result = sync.sync_history(tmp_path, CUTOFF, archives=files)
    act = result["collections"]["Codici"]["acts"]["090A0002"]
    assert act["original_match"] is False and act["original_source"] == "O"
    assert act["reconciliation"] == "eccezione_revisionata"
    assert "Testo sostituito" in git(tmp_path, "show", "HEAD~1:atti/090A0002.md")


def test_original_reviewed_exception_expires(tmp_path, monkeypatch):
    import hashlib

    from italia_corpus import history_review

    archives(tmp_path)
    files = inputs(tmp_path)
    rewrite_original(
        files, "090A0002", lambda xml: xml.replace(b"Testo iniziale", b"Testo sostituito")
    )
    with ZipFile(files["Codici"]["O"]) as o_zip:
        o_member = next(n for n in o_zip.namelist() if "_090A0002_" in n)
        o_sha = hashlib.sha256(o_zip.read(o_member)).hexdigest()
    with ZipFile(files["Codici"]["M"]) as m_zip:
        m_member = next(n for n in m_zip.namelist() if "_090A0002_" in n and "ORIGINALE" in n)
        m_sha = hashlib.sha256(m_zip.read(m_member)).hexdigest()
    monkeypatch.setattr(
        history_review,
        "REVIEWED_EXCEPTIONS",
        {(o_sha, m_sha): {"code": "090A0002", "reason": "prova", "expires": "2000-01-01"}},
    )
    # The entry is there but lapsed: the gate fails closed again.
    with pytest.raises(QualityGateError, match="Original text mismatch for 090A0002"):
        sync.sync_history(tmp_path, CUTOFF, archives=files)


def test_discovery_incremental(tmp_path, monkeypatch):
    archives(tmp_path)
    rows = [{"nomeCollezione": "Codici", "formatoCollezione": k} for k in "MOV"]
    monkeypatch.setattr(sync, "fetch_predefined_collections", lambda: rows)
    downloaded = []

    def probe(row, session):
        kind = row["formatoCollezione"]
        return {
            "etag": row.get("etag", kind),
            "length": inputs(tmp_path)["Codici"][kind].stat().st_size,
        }

    def download(params, path, cache):
        downloaded.append(params["formatoRichiesta"])
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes((tmp_path / "sources" / path.name).read_bytes())

    monkeypatch.setattr(sync, "_collection_fingerprint", probe)
    monkeypatch.setattr(sync, "_download", download)
    sync.sync_history(tmp_path, CUTOFF)
    assert sorted(downloaded) == list("MOV")
    downloaded.clear()
    rows[0]["dataCreazione"] = "tomorrow"
    sync.sync_history(tmp_path, CUTOFF)
    assert downloaded == []
    rows[0]["etag"] = "changed"
    sync.sync_history(tmp_path, CUTOFF)
    assert downloaded == ["M"]


def test_snapshot_replays_intermediate_versions_and_rejects_undated_change(tmp_path):
    from italia_corpus.converter import ConversionReport, discover_candidate
    from italia_corpus.law_history import snapshot_revisions

    archives(tmp_path)
    files = inputs(tmp_path)
    sync.sync_history(tmp_path, CUTOFF, archives=files)
    baseline, snapshot = tmp_path / "baseline", tmp_path / "snapshot"
    for root in baseline, snapshot:
        (root / "atti").mkdir(parents=True)
    first, second = "atti/060A0001.md", "atti/090A0002.md"
    (baseline / first).write_text(git(tmp_path, "show", "HEAD~3:" + first))
    candidates = []
    with ZipFile(files["Codici"]["V"]) as archive:
        for name in archive.namelist():
            candidate = discover_candidate(
                "Codici", "V", name, archive.read(name), ConversionReport()
            )
            assert candidate
            candidates.append(candidate)
            path = candidate.repo_path
            (snapshot / path).write_text(git(tmp_path, "show", "HEAD:" + path))

    def replay():
        return snapshot_revisions(
            candidates,
            {},
            baseline,
            snapshot,
            {"coverage_date": "1970-01-01", "files": {first: "old"}},
            {"coverage_date": str(CUTOFF), "files": {first: "new", second: "added"}},
            lambda *_: pytest.fail("unexpected fetch"),
            history_root=tmp_path,
        )

    revisions = replay()
    assert [(r.path, r.stamp) for r in revisions] == [
        (first, "1970-01-02"),
        (second, "1990-08-18"),
        (first, "2020-01-01"),
        (second, "2020-01-01"),
    ]
    assert "Testo 3" in revisions[0].markdown
    (snapshot / second).write_text((snapshot / second).read_text() + "???")
    with pytest.raises(QualityGateError, match="differs"):
        replay()


def verified_version(archive, code, urn, publication, day, event, markdown):
    raw = markdown.encode()
    return (
        archive,
        f"{publication}_{code}_{day}_{event}.xml",
        code,
        urn,
        day,
        event,
        publication,
        hashlib.sha256(raw).hexdigest(),
        zlib.compress(raw),
    )


def verified_db(rows):
    db = sqlite3.connect(":memory:")
    db.execute(
        "CREATE TABLE versions (archive TEXT, member TEXT, code TEXT, urn TEXT, day TEXT,"
        " event TEXT, publication TEXT NOT NULL DEFAULT '', markdown_sha256 TEXT, markdown BLOB)"
    )
    db.executemany("INSERT INTO versions VALUES (?,?,?,?,?,?,?,?,?)", rows)
    db.execute("CREATE INDEX by_markdown ON versions(markdown_sha256)")
    db.execute("CREATE INDEX versions_identity ON versions(urn, code, publication)")
    return db


def test_verified_revisions_judge_wording_not_renderer_markup():
    from italia_corpus.law_history import _verified_revisions

    urn = "urn:nir:stato:legge:1960-08-07;241"
    identity = (urn, "060A0001", "1960-08-18")
    current = "---\nversione_data: 2020-01-01\n---\nPrima parte<br>seconda\n"
    base = "---\n---\nTesto <sup>base</sup>\n"
    rows = [
        verified_version("Codici-M", "060A0001", urn, "1960-08-18", "2020-01-01", "versione", current),
        verified_version("Codici-M", "060A0001", urn, "1960-08-18", "1970-01-01", "base", base),
    ]
    events = [("2020-01-01", "versione", rows[0][7]), ("1970-01-01", "base", rows[1][7])]
    with verified_db(rows) as db:
        # The stored versions carry markup an older renderer did not produce.
        revisions = _verified_revisions(
            db, events, "atti/060A0001.md", identity,
            "Testo base", "Prima parte seconda", date(2026, 1, 1),
        )
        assert [(r.stamp, r.event) for r in revisions] == [("2020-01-01", "versione")]
        assert "<br>" in revisions[0].markdown
        # A single-event act whose two renders drifted apart connects to itself.
        assert (
            _verified_revisions(
                db, [events[0]], "atti/060A0001.md", identity,
                "Prima parte seconda", "Prima parte<br>seconda", date(2026, 1, 1),
            )
            == []
        )
        # The same wording is still required: an unknown text stays disconnected.
        with pytest.raises(QualityGateError, match="cannot connect snapshot to verified history"):
            _verified_revisions(
                db, events, "atti/060A0001.md", identity,
                "Testo introvabile", "Prima parte seconda", date(2026, 1, 1),
            )
        # A snapshot whose wording no verified version explains is rejected.
        with pytest.raises(QualityGateError, match="snapshot differs from verified history"):
            _verified_revisions(
                db, events, "atti/060A0001.md", identity,
                None, "Prima parte terza", date(2026, 1, 1),
            )
        # A stored blob that no longer matches its digest is corrupted history.
        corrupt = (*rows[0][:7], "0" * 64, rows[0][8])
        with verified_db([corrupt]) as corrupted:
            with pytest.raises(QualityGateError, match="corrupted verified version"):
                _verified_revisions(
                    corrupted, [("2020-01-01", "versione", "0" * 64)], "atti/060A0001.md",
                    identity, None, "Prima parte seconda", date(2026, 1, 1),
                )
        # An event without a stored version is missing evidence.
        with pytest.raises(QualityGateError, match="missing verified version"):
            _verified_revisions(
                db, [("2015-06-01", "versione", "f" * 64)], "atti/060A0001.md",
                identity, None, "Prima parte seconda", date(2026, 1, 1),
            )


def test_verified_revisions_judge_quote_spacing_not_wording():
    """The two Normattiva channels space «quoted passages» differently.

    The same wording with different spacing around guillemets and the
    bracketed citations they contain connects; a changed word or number does
    not.
    """
    from italia_corpus.law_history import _verified_revisions

    urn = "urn:nir:stato:legge:1960-08-07;241"
    identity = (urn, "060A0001", "1960-08-18")
    spaced = "le parole: « [decreto 8 novembre 2021, n. 207] » sono sostituite"
    unspaced = "le parole: «[decreto 8 novembre 2021, n. 207]» sono sostituite"
    rows = [
        verified_version(
            "Codici-M", "060A0001", urn, "1960-08-18", "2020-01-01", "versione",
            "---\n---\n" + spaced + "\n",
        )
    ]
    events = [("2020-01-01", "versione", rows[0][7])]
    with verified_db(rows) as db:
        # The published file keeps the unspaced render: markup only, no revision.
        assert _verified_revisions(
            db, events, "atti/060A0001.md", identity,
            unspaced, spaced, date(2026, 1, 1),
        ) == []
        # The mirrored drift connects the same way.
        assert _verified_revisions(
            db, events, "atti/060A0001.md", identity,
            spaced, unspaced, date(2026, 1, 1),
        ) == []
        # A different word inside the same quotes is wording, not markup.
        with pytest.raises(QualityGateError, match="snapshot differs from verified history"):
            _verified_revisions(
                db, events, "atti/060A0001.md", identity,
                None, spaced.replace("sostituite", "abrogate"), date(2026, 1, 1),
            )
        # A changed citation number in the previous snapshot is wording too.
        with pytest.raises(QualityGateError, match="cannot connect snapshot to verified history"):
            _verified_revisions(
                db, events, "atti/060A0001.md", identity,
                unspaced.replace("n. 207", "n. 208"), spaced, date(2026, 1, 1),
            )


def test_verified_revisions_audited_baseline_exception_is_digest_pinned_and_expiring(monkeypatch):
    from italia_corpus import history_review
    from italia_corpus.law_history import _verified_revisions

    urn = "urn:nir:stato:decreto.del.presidente.della.repubblica:1988-09-22;447"
    code = "088G0492"
    identity = (urn, code, "1988-10-24")
    before_body = "Testo consolidato parziale pubblicato il 2026-11-11\n"
    before_sha = hashlib.sha256(before_body.encode()).hexdigest()
    older = "---\n---\nTesto retroattivo 2026-09-30\n"
    mid = "---\n---\nTesto vigente 2026-11-19\n"
    latest = "---\n---\nTesto vigente 2026-12-02\n"
    rows = [
        verified_version("Codici-M", code, urn, "1988-10-24", "2026-09-30", "versione", older),
        verified_version("Codici-M", code, urn, "1988-10-24", "2026-11-19", "versione", mid),
        verified_version("Codici-M", code, urn, "1988-10-24", "2026-12-02", "versione", latest),
    ]
    events = [
        ("2026-09-30", "versione", rows[0][7]),
        ("2026-11-19", "versione", rows[1][7]),
        ("2026-12-02", "versione", rows[2][7]),
    ]
    monkeypatch.setitem(
        history_review.BASELINE_EXCEPTIONS,
        (urn, code, before_sha),
        history_review.BaselineException("2026-11-11", date(2099, 1, 1), "audited test"),
    )
    with verified_db(rows) as db:
        # Only verified revisions strictly after the audited baseline date are emitted.
        revisions = _verified_revisions(
            db, events, "atti/088G0492.md", identity,
            before_body, "Testo vigente 2026-12-02\n", date(2026, 12, 14),
        )
        assert [(r.stamp, r.event) for r in revisions] == [
            ("2026-11-19", "versione"),
            ("2026-12-02", "versione"),
        ]
        # When no event occurred after the baseline cutoff, after_body is still verified and [] is returned.
        assert _verified_revisions(
            db, [events[0]], "atti/088G0492.md", identity,
            before_body, "Testo retroattivo 2026-09-30\n", date(2026, 12, 14),
        ) == []
        # The new snapshot must still match the newest verified event.
        with pytest.raises(QualityGateError, match="snapshot differs from verified history"):
            _verified_revisions(
                db, events, "atti/088G0492.md", identity,
                before_body, "Testo non verificato\n", date(2026, 12, 14),
            )
        # A 1-byte change in before_body misses the digest pin and fails closed.
        with pytest.raises(QualityGateError, match="cannot connect snapshot to verified history"):
            _verified_revisions(
                db, events, "atti/088G0492.md", identity,
                before_body + " ", "Testo vigente 2026-12-02\n", date(2026, 12, 14),
            )
        # An expired exception fails closed.
        monkeypatch.setitem(
            history_review.BASELINE_EXCEPTIONS,
            (urn, code, before_sha),
            history_review.BaselineException("2026-11-11", date(2020, 1, 1), "expired"),
        )
        with pytest.raises(QualityGateError, match="cannot connect snapshot to verified history"):
            _verified_revisions(
                db, events, "atti/088G0492.md", identity,
                before_body, "Testo vigente 2026-12-02\n", date(2026, 12, 14),
            )


def test_verified_revisions_connects_unversioned_original():
    from italia_corpus.law_history import _verified_revisions

    urn = "urn:nir:stato:legge:1960-08-07;241"
    identity = (urn, "060A0001", "1960-08-18")
    current = "---\nversione_data: 2020-01-01\n---\nPrima parte seconda\n"
    original = "---\n---\nTesto base\n"
    rows = [
        verified_version("Codici-M", "060A0001", urn, "1960-08-18", "2020-01-01", "versione", current),
        # The 1970 cut keeps the original out of the timeline, but the versions
        # table still vouches for the text.
        verified_version("Codici-O", "060A0001", urn, "1960-08-18", "1960-08-18", "pubblicazione", original),
    ]
    with verified_db(rows) as db:
        revisions = _verified_revisions(
            db, [("2020-01-01", "versione", rows[0][7])], "atti/060A0001.md", identity,
            "Testo base", "Prima parte seconda", date(2026, 1, 1),
        )
    assert [r.stamp for r in revisions] == ["2020-01-01"]


def test_verified_revisions_connects_pre1970_baseline_on_new_path():
    """A pre-1970 baseline act re-rendered on a new path has no timeline event.

    Its snapshot wording must still be one of the verified versions, and an
    unknown wording stays disconnected.
    """
    from italia_corpus.law_history import _verified_revisions

    urn = "urn:nir:stato:legge.costituzionale:1947-02-21;1"
    identity = (urn, "047U0001", "1947-02-22")
    baseline = "---\n---\nTesto originale\n"
    rows = [
        verified_version(
            "Codici-O", "047U0001", urn, "1947-02-22", "1947-02-22", "pubblicazione", baseline
        ),
    ]
    with verified_db(rows) as db:
        # Same wording, newer renderer, brand-new path: no event explains it,
        # the verified version does. No revision is fabricated.
        assert _verified_revisions(
            db, [], "atti/047U0001-a04936fb69e7.md", identity,
            None, "Testo <br>originale", date(2026, 12, 14),
        ) == []
        # Unknown wording on the new path is rejected.
        with pytest.raises(QualityGateError, match="cannot connect snapshot to verified history"):
            _verified_revisions(
                db, [], "atti/047U0001-a04936fb69e7.md", identity,
                None, "Testo introvabile", date(2026, 12, 14),
            )
        # An existing path keeps its verified baseline through a renderer drift.
        assert _verified_revisions(
            db, [], "atti/047U0001.md", identity,
            "Testo originale", "Testo <br>originale", date(2026, 12, 14),
        ) == []
        # Changed wording on an eventless act is verified only by a version.
        with pytest.raises(QualityGateError, match="snapshot differs from verified history"):
            _verified_revisions(
                db, [], "atti/047U0001.md", identity,
                "Testo originale", "Testo modificato", date(2026, 12, 14),
            )
        # A baseline wording that no version vouches for stays disconnected.
        with pytest.raises(QualityGateError, match="cannot connect snapshot to verified history"):
            _verified_revisions(
                db, [], "atti/047U0001.md", identity,
                "Testo introvabile", "Testo introvabile", date(2026, 12, 14),
            )


def test_snapshot_revisions_leans_on_supplemental_channel(tmp_path):
    """Supplemental imports sit outside the dated history by design.

    The Costituzione arrives as a brand-new path with no timeline event and no
    verified version; its acquisition gates vouch for it. The same shape from
    a timeline channel stays rejected.
    """
    from italia_corpus.akn import akn_xml_to_markdown
    from italia_corpus.converter import ConversionReport, discover_candidate
    from italia_corpus.law_history import snapshot_revisions
    from italia_corpus.supplemental import NORMATTIVA_COLLECTION

    archives(tmp_path)
    sync.sync_history(tmp_path, CUTOFF, archives=inputs(tmp_path))
    baseline, snapshot = tmp_path / "baseline", tmp_path / "snapshot"
    for root in baseline, snapshot:
        (root / "atti").mkdir(parents=True)
    template = (Path(__file__).parent / "fixtures/first_version.akn").read_text()

    def act(code: str, urn: str, day: str) -> str:
        return (
            template.replace("090G0294", code)
            .replace("urn:nir:stato:legge:1990-08-07;241", urn)
            .replace("1990-08-18", day)
            .replace("1990-09-02", day)
            .replace("1990", day[:4])
        )

    supplemental_xml = act("047U0001", "urn:nir:stato:costituzione", "1947-12-27")
    timeline_xml = act("095A9999", "urn:nir:stato:legge:1995-06-01;999", "1995-06-08")
    candidates = [
        discover_candidate(
            collection, "V", f"{day}_{code}_V0.xml", xml.encode(), ConversionReport()
        )
        for collection, code, urn, day, xml in [
            (NORMATTIVA_COLLECTION, "047U0001", "urn:nir:stato:costituzione", "1947-12-27", supplemental_xml),
            ("Codici", "095A9999", "urn:nir:stato:legge:1995-06-01;999", "1995-06-08", timeline_xml),
        ]
    ]
    assert all(candidates)
    manifest_files = {}
    for candidate in candidates:
        _, markdown, _ = akn_xml_to_markdown(
            candidate.content, {}, candidate.repo_path, "V"
        )
        (snapshot / candidate.repo_path).write_text(markdown)
        manifest_files[candidate.repo_path] = "rendered"

    def replay(active):
        return snapshot_revisions(
            active,
            {},
            baseline,
            snapshot,
            {"coverage_date": "1970-01-01", "files": {"atti/sentinel.md": "old"}},
            {"coverage_date": str(CUTOFF), "files": manifest_files},
            lambda *_: pytest.fail("unexpected fetch"),
            history_root=tmp_path,
        )

    assert replay(candidates[:1]) == []
    with pytest.raises(QualityGateError, match="cannot connect snapshot to verified history"):
        replay(candidates[1:])


def test_snapshot_revisions_tolerates_renderer_drift(tmp_path):
    from italia_corpus.converter import ConversionReport, discover_candidate
    from italia_corpus.law_history import snapshot_revisions

    archives(tmp_path)
    files = inputs(tmp_path)
    sync.sync_history(tmp_path, CUTOFF, archives=files)
    baseline, snapshot = tmp_path / "baseline", tmp_path / "snapshot"
    for root in baseline, snapshot:
        (root / "atti").mkdir(parents=True)
    first, second = "atti/060A0001.md", "atti/090A0002.md"
    (baseline / first).write_text(git(tmp_path, "show", "HEAD~3:" + first))
    candidates = []
    with ZipFile(files["Codici"]["V"]) as archive:
        for name in archive.namelist():
            candidate = discover_candidate(
                "Codici", "V", name, archive.read(name), ConversionReport()
            )
            assert candidate
            candidates.append(candidate)
            (snapshot / candidate.repo_path).write_text(
                git(tmp_path, "show", "HEAD:" + candidate.repo_path)
            )
    previous = {"coverage_date": "1970-01-01", "files": {first: "old"}}
    manifest = {"coverage_date": str(CUTOFF), "files": {first: "new", second: "added"}}

    def replay():
        return snapshot_revisions(
            candidates,
            {},
            baseline,
            snapshot,
            previous,
            manifest,
            lambda *_: pytest.fail("unexpected fetch"),
            history_root=tmp_path,
        )

    clean = replay()
    # The same wording re-rendered by a newer renderer: table-cell glue in the
    # snapshot file, sup tags in the previous snapshot file.
    (snapshot / first).write_text(
        (snapshot / first).read_text().replace("Ultimo testo", "Ultimo<br>testo")
    )
    (baseline / first).write_text(
        (baseline / first).read_text().replace("Testo 2", "Testo <sup>2</sup>")
    )
    assert [(r.path, r.stamp, r.event) for r in replay()] == [
        (r.path, r.stamp, r.event) for r in clean
    ]
    # Wording that no verified version explains stays rejected.
    (baseline / first).write_text(
        (baseline / first).read_text().replace("Testo <sup>2</sup>", "Testo introvabile")
    )
    with pytest.raises(QualityGateError, match="cannot connect snapshot to verified history"):
        replay()


def test_overlapping_collections_and_identity_conflict(tmp_path):
    archives(tmp_path)
    files = inputs(tmp_path)
    other = tmp_path / (sync._key("Leggi") + "-O.zip")
    other.write_bytes(files["Codici"]["O"].read_bytes())
    files["Leggi"] = {"O": other}
    first = sync.sync_history(tmp_path, CUTOFF, archives=files)
    assert first["changes"] == 5 and first["acts"] == 2
    rewrite(other, lambda _, xml: xml.replace(b"Testo iniziale", b"Incompatibile"))
    with pytest.raises(QualityGateError, match="Conflicting collections"):
        sync.sync_history(tmp_path, CUTOFF, archives=files)
    assert git(tmp_path, "rev-parse", "HEAD") == first["head"]
    with pytest.raises(QualityGateError, match="disappeared"):
        sync.sync_history(tmp_path, CUTOFF, archives=inputs(tmp_path))


def test_original_only_export_omits_preamble(tmp_path):
    archives(tmp_path)
    files = inputs(tmp_path)
    name = "Atti normativi abrogati (in originale)"
    original_only = tmp_path / f"{sync._key(name)}-O.zip"
    original_only.write_bytes(files["Codici"]["O"].read_bytes())
    files[name] = {"O": original_only}
    for kind in "MO":
        rewrite(
            files["Codici"][kind],
            lambda member, xml: xml.replace(
                b"<body>", b"<preamble><p>IL PRESIDENTE DELLA REPUBBLICA</p>"
                b"<p>Promulga:</p></preamble><body>"
            ) if "090A0002_ORIGINALE" in member else xml,
        )
    result = sync.sync_history(tmp_path, CUTOFF, archives=files)
    (decision,) = result["overlap_reconciliations"]["090A0002"]["1990-08-18"]
    assert decision == {"class": "preambolo", "collections": ["Codici", name], "selected": "Codici"}
    assert "IL PRESIDENTE" in git(tmp_path, "show", "HEAD~1:atti/090A0002.md")

    rewrite(original_only, lambda _, xml: xml.replace(b"Testo iniziale", b"Altro testo"))
    with pytest.raises(QualityGateError, match="Conflicting collections"):
        sync.sync_history(tmp_path, CUTOFF, archives=files)
    assert git(tmp_path, "rev-parse", "HEAD") == result["head"]


@pytest.mark.parametrize("changed", ["none", "expired", "digest", "third"])
def test_overlap_exception_pins_sources_and_checks_every_candidate(tmp_path, monkeypatch, changed):
    archives(tmp_path)
    files = inputs(tmp_path)
    other = tmp_path / f"{sync._key('Leggi')}-M.zip"
    other.write_bytes(files["Codici"]["M"].read_bytes())
    rewrite(other, lambda n, xml: xml.replace(b"Ultimo testo", b"Testo divergente")
            if "090A0002" in n else xml)
    files["Leggi"] = {"M": other}
    with sqlite3.connect(tmp_path / "history.sqlite") as db:
        sync._index(db, files, {}, 1)
        urn, *left = db.execute(
            "SELECT urn,archive,source_sha256,body_sha256 FROM versions"
            " WHERE archive='Codici-M' AND code='090A0002' AND day='2020-01-01'"
        ).fetchone()
        right = db.execute(
            "SELECT archive,source_sha256,body_sha256 FROM versions"
            " WHERE archive=? AND code='090A0002' AND day='2020-01-01'", (other.stem,),
        ).fetchone()
        pin = overlap_digest(((urn, "090A0002", "1990-08-18"), "2020-01-01", tuple(left), right))
    expiry = date.min if changed == "expired" else date.max
    monkeypatch.setitem(OVERLAP_EXCEPTIONS, pin, OverlapException(expiry, "Dated source review"))
    if changed == "digest":
        rewrite(other, lambda n, xml: xml + b"\n" if "090A0002" in n else xml)
    elif changed == "third":
        third = tmp_path / f"{sync._key('Testi Unici')}-M.zip"
        third.write_bytes(files["Codici"]["M"].read_bytes())
        rewrite(third, lambda n, xml: xml.replace(b"Ultimo testo", b"Testo terzo")
                if "090A0002" in n else xml)
        files["Testi Unici"] = {"M": third}
    if changed != "none":
        with pytest.raises(QualityGateError, match="Conflicting collections"):
            sync.sync_history(tmp_path, CUTOFF, archives=files)
    else:
        report = sync.sync_history(tmp_path, CUTOFF, archives=files)
        (review,) = report["overlap_reconciliations"]["090A0002"]["2020-01-01"]
        assert review["selected"] == "Codici"
        assert report["review_expires"] == expiry.isoformat()
        assert "Ultimo testo" in git(tmp_path, "show", "HEAD:atti/090A0002.md")


@pytest.mark.parametrize("reviewed", [False, True])
def test_overlapping_collections_share_the_exact_reconciled_original(tmp_path, monkeypatch, reviewed):
    archives(tmp_path)
    files = inputs(tmp_path)
    other = tmp_path / (sync._key("Leggi") + "-O.zip")
    other.write_bytes(files["Codici"]["O"].read_bytes())
    files["Leggi"] = {"O": other}
    if reviewed:
        selected = b"Testo sostituito"
        rewrite_original(files, "090A0002", lambda xml: xml.replace(b"Testo iniziale", selected))
        digests = []
        for path in (files["Codici"]["O"], other):
            with ZipFile(path) as source:
                member = next(n for n in source.namelist() if "090A0002" in n)
                digests.append(hashlib.sha256(source.read(member)).hexdigest())
        monkeypatch.setitem(
            REVIEWED_EXCEPTIONS, tuple(digests),
            {"reason": "Reviewed source pair", "expires": date.max.isoformat()},
        )
    else:
        selected = b"IL PRESIDENTE DELLA REPUBBLICA"
        rewrite_original(files, "090A0002", lambda xml: xml.replace(
            b"<body>", b"<body><p>" + selected + b"</p>"
        ))
    first = sync.sync_history(tmp_path, CUTOFF, archives=files)
    assert first["changes"] == 5
    assert selected.decode() in git(tmp_path, "show", "HEAD~1:atti/090A0002.md")

    # Even an equivalent render of the M original needs the exact source XML.
    rewrite(other, lambda n, xml: xml + b"\n" if "090A0002" in n else xml)
    with pytest.raises(QualityGateError, match="Conflicting collections"):
        sync.sync_history(tmp_path, CUTOFF, archives=files)
    assert git(tmp_path, "rev-parse", "HEAD") == first["head"]


def test_unresolved_current_never_advances_history(tmp_path):
    archives(tmp_path)
    files = inputs(tmp_path)
    first = sync.sync_history(tmp_path, CUTOFF, archives=files)
    with ZipFile(files["Codici"]["V"]) as archive:
        raw = archive.read(next(n for n in archive.namelist() if "090A0002" in n))
    for day in ("2020-02-01", str(CUTOFF)):
        (tmp_path / f"sources/090A0002-{day}.xml").write_bytes(raw.replace(b"Ultimo testo", b"C"))
    rewrite(
        files["Codici"]["V"],
        lambda n, xml: xml.replace(b"Ultimo testo", b"B") if "090A0002" in n else xml,
    )
    with pytest.raises(QualityGateError, match="Unresolved"):
        sync.sync_history(tmp_path, CUTOFF, archives=files)
    assert git(tmp_path, "rev-parse", "HEAD") == first["head"]


@pytest.mark.parametrize(("payload", "message"), [
    (b"\n" * 51 + b"<!DOCTYPE html>\n<head>\n </body>", "received HTML"),
    (b"<akomaNtoso><act></akomaNtoso>", "mismatched tag"),
    (b"<html><body/></html>", "received HTML"),
    (b"<response/>", "XML root is not Akoma Ntoso"),
    (b"broken", "syntax error"),
    (b"<act>\x00</act>", "invalid token"),
])
def test_direct_export_errors_include_collection_identity_and_url(tmp_path, monkeypatch,
                                                                  payload, message):
    archives(tmp_path)
    files = inputs(tmp_path)
    rewrite(files["Codici"]["V"], lambda n, xml: xml.replace(b"Ultimo testo", b"Corrente")
            if "090A0002" in n else xml)
    monkeypatch.setattr(pipeline, "_fetch_direct_akn", lambda *_: payload)
    with sqlite3.connect(tmp_path / "history.sqlite") as db:
        sync._index(db, files, {}, 1)
        with pytest.raises(QualityGateError, match=message) as failure:
            sync._plan(db, files, CUTOFF, tmp_path / "direct", True, {}, {})
    assert "Codici/090A0002 (urn:nir:stato:legge:1990-08-07;241)" in str(failure.value)
    assert (
        "https://www.normattiva.it/do/atto/caricaAKN?"
        "dataGU=19900818&codiceRedaz=090A0002&dataVigenza=20200201" in str(failure.value)
    )
    assert not list((tmp_path / "direct").glob("*.xml"))


@pytest.mark.parametrize("changed", [False, True])
def test_current_initial_text_is_checked_against_m_and_keeps_publication_facsimile(
    tmp_path, monkeypatch, changed,
):
    archives(tmp_path)
    files = inputs(tmp_path)
    for kind in "MV":
        with ZipFile(files["Codici"][kind]) as archive:
            other = [(n, archive.read(n)) for n in archive.namelist() if "060A0001" in n]
        with ZipFile(files["Codici"]["O"]) as archive:
            original = next(n for n in archive.namelist() if "090A0002" in n)
            xml = archive.read(original)
        if kind == "V":
            current = b"Testo divergente." if changed else b"Testo\n    iniziale."
            xml = xml.replace(b"Testo iniziale.", current)
        with ZipFile(files["Codici"][kind], "w") as archive:
            archive.writestr(original, xml)
            for name, raw in other:
                archive.writestr(name, raw)
    rewrite_original(files, "090A0002", lambda xml: xml.replace(
        b"<body>", b"<body><p>IL PRESIDENTE DELLA REPUBBLICA</p>"
    ))
    monkeypatch.setattr(pipeline, "_fetch_direct_akn", lambda *_: pytest.fail("unneeded query"))
    if changed:
        with pytest.raises(QualityGateError, match="Codici/090A0002.*conflicting versions"):
            sync.sync_history(tmp_path, CUTOFF, archives=files)
        return
    result = sync.sync_history(tmp_path, CUTOFF, archives=files)
    act = result["collections"]["Codici"]["acts"]["090A0002"]
    assert act["current_match"] is True
    assert act["original_source"] == "O"
    assert "IL PRESIDENTE" in git(tmp_path, "show", "HEAD:atti/090A0002.md")


@pytest.mark.parametrize(("change", "selected"), [
    (None, "V"), (None, "M"), ("direct", "V"), ("current", "V"),
])
def test_current_review_pins_both_dated_exports_and_archive_members(
    tmp_path, monkeypatch, change, selected,
):
    from italia_corpus import history

    class ReplayClock(datetime):
        day = date(2026, 12, 13)

        @classmethod
        def now(cls, tz=None):
            return datetime.combine(cls.day, time(12), tzinfo=tz)

    monkeypatch.setattr(history, "datetime", ReplayClock)
    monkeypatch.setattr(sync, "datetime", ReplayClock)
    archives(tmp_path)
    files = inputs(tmp_path)
    with ZipFile(files["Codici"]["M"]) as archive:
        raw = archive.read(next(n for n in archive.namelist() if "090A0002_VIGENZA_2020-02" in n))
    with ZipFile(files["Codici"]["V"]) as archive:
        current = archive.read(next(n for n in archive.namelist() if "090A0002" in n))
    edited = current.replace(b"Ultimo testo", b"Resa vigente")
    direct = current.replace(b"Ultimo testo", b"Resa diretta")
    for day in ("2020-02-01", str(CUTOFF)):
        text = direct if change != "direct" or day != str(CUTOFF) else current
        (tmp_path / f"sources/090A0002-{day}.xml").write_bytes(text)
    rewrite(
        files["Codici"]["V"],
        lambda n, xml: (
            edited.replace(b"vigente", b"inattesa") if change == "current" else edited
        ) if "090A0002" in n else xml,
    )
    key = tuple(hashlib.sha256(xml).hexdigest() for xml in (raw, edited, direct))
    review = {"reason": "Rubric rendering", "expires": "2026-12-13"}
    if selected == "M":
        review["selected"] = selected
    monkeypatch.setitem(history.CURRENT_EXCEPTIONS, key, review)
    if change:
        with pytest.raises(QualityGateError, match="Unresolved"):
            sync.sync_history(tmp_path, CUTOFF, archives=files)
    else:
        result = sync.sync_history(tmp_path, CUTOFF, archives=files)
        assert result["review_expires"] == review["expires"]
        resolution = result["collections"]["Codici"]["acts"]["090A0002"]["resolution"]
        assert resolution["review"] == review
        assert resolution["selected"] == selected
        expected = "Ultimo testo" if selected == "M" else "Resa vigente"
        assert expected in git(tmp_path, "show", "HEAD:atti/090A0002.md")
        ReplayClock.day = date(2026, 12, 14)
        with pytest.raises(QualityGateError, match="Unresolved"):
            sync.sync_history(tmp_path, CUTOFF, archives=files)
        assert git(tmp_path, "rev-parse", "HEAD") == result["head"]


def test_local_runner_starts_before_schedule_without_credentials(tmp_path, monkeypatch):
    from italia_corpus import runner

    archives(tmp_path)
    monkeypatch.setattr(runner, "PUBLISH_TARGET", "local")
    monkeypatch.setenv("NORMATTIVA_HISTORY", "1")
    monkeypatch.setenv("PUBLISH_HISTORY", "0")
    monkeypatch.setenv("HISTORY_COLLECTIONS", "Codici")
    monkeypatch.setenv("HEARTBEAT_FILE", str(tmp_path / "heartbeat"))
    monkeypatch.setenv("LAST_FULL_RUN_FILE", str(tmp_path / "last"))
    monkeypatch.delenv("NORMATTIVA_STOP_AT", raising=False)
    monkeypatch.setenv("RUN_AT", "09:00")
    monkeypatch.setenv("RUN_DAYS", "mon")
    monkeypatch.setattr(runner, "_seconds_until", lambda *a, **k: 60)
    monkeypatch.setattr(runner, "publish_normattiva_snapshot", pytest.fail)
    monkeypatch.setattr(runner, "_install_sigterm_handler", lambda: None)

    def discover(root, selected):
        assert selected == {"Codici"}
        return inputs(tmp_path), {}

    def stop(*args):
        raise KeyboardInterrupt

    monkeypatch.setattr(sync, "_discover", discover)
    monkeypatch.setattr(runner.time, "sleep", stop)
    with pytest.raises(KeyboardInterrupt):
        runner.run_normattiva_loop(str(tmp_path / "work"), tmp_path / "cache")
    assert git(tmp_path / "cache/history", "rev-list", "--count", "HEAD") == "4"


def test_publication_requires_snapshot_gate_and_explicit_opt_in(tmp_path, monkeypatch):
    from italia_corpus import runner

    monkeypatch.setattr(runner, "PUBLISH_TARGET", "git")
    monkeypatch.setenv("NORMATTIVA_HISTORY", "1")
    monkeypatch.setenv("PUBLISH_HISTORY", "1")
    monkeypatch.delenv("HISTORY_COLLECTIONS", raising=False)
    monkeypatch.delenv("HF_DATASET_REPO", raising=False)
    calls = []
    (tmp_path / "history").mkdir()
    monkeypatch.setattr(sync, "sync_history", lambda *a, **kw: {"head": "abc"})
    monkeypatch.setattr(runner, "_publish_history", lambda root: calls.append("published"))

    def fail(*args, **kwargs):
        raise QualityGateError("coverage")

    monkeypatch.setattr(runner, "publish_normattiva_snapshot", fail)
    with pytest.raises(QualityGateError, match="coverage"):
        runner.run_normattiva_snapshot(str(tmp_path), tmp_path)
    assert calls == []
    monkeypatch.setattr(
        runner, "publish_normattiva_snapshot", lambda *a, **kw: calls.append("snapshot")
    )
    monkeypatch.setattr(runner, "_upstream_fresh", lambda cache: True)
    runner.run_normattiva_snapshot(str(tmp_path), tmp_path)
    assert calls == ["snapshot", "published"]
    monkeypatch.setenv("PUBLISH_HISTORY", "0")
    runner.run_normattiva_snapshot(str(tmp_path), tmp_path)
    assert calls == ["snapshot", "published"]


def test_urn_collision_keeps_both_decrees_and_published_paths(tmp_path):
    from pathlib import Path

    name = "DL decaduti"
    paths = {kind: tmp_path / f"{sync._key(name)}-{kind}.zip" for kind in "MOV"}
    template = (Path(__file__).parent / "fixtures/first_version.akn").read_text()
    urns = [
        "urn:nir:stato:decreto.legge:1994-03-17;181",
        "urn:nir:stato:decreto.legge:1994-01-17;35",
    ]
    for i, urn in enumerate(urns):
        publication = ("1994-03-18", "1994-01-18")[i]
        prefix = f"{publication}_094G0047_"
        xml = (
            template.replace("090G0294", "094G0047")
            .replace("urn:nir:stato:legge:1990-08-07;241", urn)
            .replace("1990-08-18", publication)
        )
        for kind, path in paths.items():
            with ZipFile(path, "a") as archive:
                if kind in "OM":
                    archive.writestr(prefix + "ORIGINALE_V0.xml", xml)
                if kind in "MV":
                    archive.writestr(
                        prefix + "VIGENZA_1994-07-16_V2.xml",
                        xml.replace("Testo iniziale", f"Testo {i}"),
                    )
        result = sync.sync_history(tmp_path, CUTOFF, archives={name: paths})
        assert result["added"] == 2
        assert urns[0] in git(tmp_path, "show", "HEAD:atti/094G0047.md")
    assert result["acts"] == 2
    filenames = git(tmp_path, "ls-tree", "-r", "--name-only", "HEAD").splitlines()
    assert len(filenames) == 2
    second = next(f for f in filenames if f.startswith("atti/094G0047-"))
    assert urns[1] in git(tmp_path, "show", "HEAD:" + second)
    assert "Testo 1" in git(tmp_path, "show", "HEAD:" + second)
    assert sync.sync_history(tmp_path, CUTOFF, archives={name: paths})["added"] == 0
    git(tmp_path, "fsck", "--strict")


@pytest.mark.parametrize("old_key", ["code", "urn", "urn,code"])
def test_migration_preserves_rowids_and_rejects_duplicate_act(tmp_path, old_key):
    import sqlite3
    from italia_corpus.history import _schema

    with sqlite3.connect(tmp_path / "old.sqlite") as db:
        db.execute(f"""CREATE TABLE versions (
            archive TEXT, member TEXT, code TEXT, urn TEXT, day TEXT, event TEXT, articles INTEGER,
            source_sha256 TEXT, body_sha256 TEXT, markdown_sha256 TEXT, markdown BLOB,
            PRIMARY KEY (archive,member), UNIQUE (archive,{old_key},day,event))""")
        db.execute("""INSERT INTO versions(rowid,archive,member,code,urn,day,event,markdown)
                      VALUES(42,'M','1994-03-18_094G0047_VIGENZA_1994-07-16_V1.xml','094G0047','urn:a','1994-07-16','versione',x'AB')""")
        db.execute("CREATE TABLE plans (name TEXT PRIMARY KEY, plan TEXT)")
        db.execute("INSERT INTO plans VALUES ('old','obsolete')")
        _schema(db)
        assert not db.execute("SELECT * FROM plans").fetchall()
        db.execute("INSERT INTO plans VALUES ('new','valid')")
        _schema(db)
        assert db.execute("SELECT * FROM plans").fetchall() == [("new", "valid")]
        assert db.execute("SELECT rowid,markdown FROM versions").fetchone() == (42, b"\xab")
        sql = """INSERT INTO versions(archive,member,code,urn,day,event,publication)
                 VALUES('M',?,'094G0047',?,'1994-07-16','versione','1994-03-18')"""
        db.execute(sql, ("new", "urn:b"))
        db.execute(sql.replace("094G0047", "094G0048"), ("other", "urn:a"))
        with pytest.raises(sqlite3.IntegrityError):
            db.execute(sql, ("another", "urn:a"))


def test_sync_history_pauses_cleanly_at_deadline_without_failure_json(tmp_path):
    from italia_corpus.converter import SnapshotDeadlineReached

    archives(tmp_path)
    files = inputs(tmp_path)
    with pytest.raises(SnapshotDeadlineReached) as exc_info:
        sync.sync_history(tmp_path, CUTOFF, archives=files, deadline_monotonic=0.0)
    assert exc_info.value.phase == "history_index"
    assert not (tmp_path / "failure.json").exists()
    result = sync.sync_history(tmp_path, CUTOFF, archives=files)
    assert result["acts"] == 2 and result["added"] == 5


@pytest.mark.parametrize("kind", ["O", "V"])
def test_wrapped_xml_requires_exact_matching_multiversion(tmp_path, kind):
    import hashlib
    from pathlib import Path
    from italia_corpus.history import TRUNCATED_XML_SIZE as size, _recover_wrapped_xml, _render

    template = (Path(__file__).parent / "fixtures/first_version.akn").read_bytes()
    full = template + b" " * size + b"\n"
    offset = len(full) % size
    wrapped = full[-offset:] + full[-size:-offset]
    prefix = "act/1990-08-18_090G0294_"
    original = prefix + "ORIGINALE_V0.xml"
    version = "1991-01-01" if kind == "V" else None
    member = prefix + f"VIGENZA_{version}_V0.xml" if version else original
    multi = tmp_path / "test-M.zip"
    with ZipFile(multi, "w") as archive:
        archive.writestr(original, full if kind == "O" else template)
        archive.writestr(prefix + "VIGENZA_1990-08-18_V1.xml", full)
        archive.writestr(prefix + "VIGENZA_1992-01-01_V2.xml", template)
    path = tmp_path / f"test-{kind}.zip"
    with ZipFile(path, "w") as archive:
        archive.writestr(member, wrapped)
    row = _render((path, member, None), multiversion=multi)
    assert row[7] == hashlib.sha256(full).hexdigest()
    assert _recover_wrapped_xml(multi, member, version, b"!" + wrapped[1:]) is None


def test_history_render_recovers_truncated_1mib_xml_from_recovery_cache(tmp_path):
    import hashlib
    from pathlib import Path
    from italia_corpus.history import TRUNCATED_XML_SIZE, _render

    template = (Path(__file__).parent / "fixtures/first_version.akn").read_bytes()
    truncated = template[:200] + b" " * (TRUNCATED_XML_SIZE - 200)
    assert len(truncated) == TRUNCATED_XML_SIZE
    member = "1990-08-18_090G0294_VIGENZA_1990-08-18_V0.xml"
    archive_path = tmp_path / "test-M.zip"
    with ZipFile(archive_path, "w") as zf:
        zf.writestr(member, truncated)
    recovery_dir = tmp_path / "recovery"
    recovery_dir.mkdir()
    digest = hashlib.sha256(f"{archive_path.stem}:{member}".encode()).hexdigest()
    (recovery_dir / f"{digest}.xml").write_bytes(template)

    row = _render((archive_path, member, None, recovery_dir))
    assert row[2] == "090G0294"
    assert row[3] == "urn:nir:stato:legge:1990-08-07;241"


def test_render_accepts_articleless_nonempty_act_and_rejects_empty_body(tmp_path) -> None:
    from pathlib import Path

    from italia_corpus.history import _render, decompress_markdown_blob
    from italia_corpus.snapshot import QualityGateError

    template = (Path(__file__).parent / "fixtures/first_version.akn").read_text(encoding="utf-8")
    body_start = template.index("<body>")
    body_end = template.index("</body>") + len("</body>")
    articleless = (
        template[:body_start]
        + "<body><p>Tariffa in formato grafico</p></body>"
        + template[body_end:]
    )
    empty = template[:body_start] + "<body></body>" + template[body_end:]
    member_ok = "1990-08-18_090G0294_ORIGINALE_V0.xml"
    member_empty = "1990-08-18_090G0294_ORIGINALE_V1.xml"
    archive_path = tmp_path / "test-O.zip"
    with ZipFile(archive_path, "w") as zf:
        zf.writestr(member_ok, articleless)
        zf.writestr(member_empty, empty)

    row = _render((archive_path, member_ok, None))
    assert row[6] == 0
    assert "Tariffa in formato grafico" in decompress_markdown_blob(row[10]).decode("utf-8")

    with pytest.raises(QualityGateError, match="Empty historical text"):
        _render((archive_path, member_empty, None))


def test_shared_urn_has_separate_git_events_and_snapshot_revisions(tmp_path):
    from pathlib import Path
    from italia_corpus.converter import ConversionReport, discover_candidate
    from italia_corpus.history import _identities, _identities_urn_index
    from italia_corpus.law_history import snapshot_revisions

    files = inputs(tmp_path)
    (tmp_path / "sources").mkdir()
    template = (Path(__file__).parent / "fixtures/first_version.akn").read_text()
    codes = ("061U0408", "061U9206", "061U9207")
    for code in codes:
        prefix = f"1990-08-18_{code}_"
        xml = template.replace("090G0294", code).replace("Testo iniziale", f"Originale {code}")
        final = xml.replace("Originale", "Modificato")
        for kind, path in files["Codici"].items():
            with ZipFile(path, "a") as archive:
                if kind in "OM":
                    archive.writestr(prefix + "ORIGINALE_V0.xml", xml)
                if kind in "MV":
                    archive.writestr(prefix + "VIGENZA_2011-02-10_V1.xml", final)
        result = sync.sync_history(tmp_path, CUTOFF, archives=files)
        assert result["added"] == 2
    assert result["acts"] == 3 and result["changes"] == 6
    assert sync.sync_history(tmp_path, CUTOFF, archives=files)["added"] == 0
    current = files["Codici"]["V"]
    assert not _identities_urn_index(_identities(current))
    snapshot = tmp_path / "snapshot"
    (snapshot / "atti").mkdir(parents=True)
    candidates = []
    with ZipFile(current) as archive:
        for name in archive.namelist():
            candidate = discover_candidate(
                "Codici", "V", name, archive.read(name), ConversionReport()
            )
            assert candidate
            candidates.append(candidate)
            path = candidate.repo_path
            (snapshot / path).write_text(git(tmp_path, "show", "HEAD:" + path))
    revisions = snapshot_revisions(
        candidates, {}, tmp_path / "baseline", snapshot,
        {"coverage_date": "1970-01-01", "files": {"old": "old"}},
        {"coverage_date": str(CUTOFF), "files": {c.repo_path: "new" for c in candidates}},
        lambda *_: pytest.fail("unexpected fetch"), history_root=tmp_path,
    )
    for code in codes:
        texts = [r.markdown for r in revisions if r.path == f"atti/{code}.md"]
        assert len(texts) == 2
        assert f"Originale {code}" in texts[0] and f"Modificato {code}" in texts[1]
    git(tmp_path, "fsck", "--strict")


def test_shared_urn_cannot_hide_missing_editorial_code(tmp_path):
    from pathlib import Path

    name = "Regi decreti"
    files = {kind: tmp_path / f"{sync._key(name)}-{kind}.zip" for kind in "MV"}
    xml = (Path(__file__).parent / "fixtures/first_version.akn").read_text()
    with ZipFile(files["M"], "w") as archive:
        for code in ("061U9206", "061U9207"):
            archive.writestr(
                f"1990-08-18_{code}_ORIGINALE_V0.xml", xml.replace("090G0294", code)
            )
    with ZipFile(files["V"], "w") as archive:
        archive.writestr(
            "1990-08-18_061U9206_VIGENZA_2011-02-10_V1.xml",
            xml.replace("090G0294", "061U9206"),
        )
    with pytest.raises(QualityGateError, match="Different act inventories"):
        sync.sync_history(tmp_path, CUTOFF, archives={name: files})
    assert not (tmp_path / "state.json").exists()


def test_shared_urn_and_code_preserve_publications_and_legacy_path(tmp_path):
    from pathlib import Path
    from italia_corpus.converter import ConversionReport, discover_candidate
    from italia_corpus.law_history import snapshot_revisions

    template = (Path(__file__).parent / "fixtures/first_version.akn").read_text()
    collection = "Regi decreti"
    path = tmp_path / f"{sync._key(collection)}-M.zip"
    files = {collection: {"M": path}}
    for day in ("1866-02-17", "1866-02-18"):
        xml = (
            template.replace("090G0294", "065U2753")
            .replace("1990-08-18", day)
            .replace("1990-09-02", "2010-12-16")
            .replace("Testo iniziale", f"Atto {day}")
        )
        prefix = f"{day}_065U2753_"
        name = prefix + "VIGENZA_2010-12-16_V1.xml"
        final = xml.replace("Atto", "Versione")
        with ZipFile(path, "a") as archive:
            archive.writestr(prefix + "ORIGINALE_V0.xml", xml)
            archive.writestr(name, final)
        result = sync.sync_history(tmp_path, CUTOFF, archives=files)
        assert result["added"] == 1
        if day == "1866-02-17":
            state = tmp_path / "state.json"
            checkpoint = json.loads(state.read_text())
            del checkpoint["publications"]
            state.write_text(json.dumps(checkpoint))
    assert result["acts"] == 2
    assert "Versione 1866-02-17" in git(tmp_path, "show", "HEAD:atti/065U2753.md")
    stems = json.loads((tmp_path / "state.json").read_text())["publications"]
    assert sorted(stems.values()) == ["1866-02-17", "1866-02-18"]
    second = next(stem for stem in stems if stems[stem] == "1866-02-18")
    text = git(tmp_path, "show", f"HEAD:atti/{second}.md")
    assert "Versione 1866-02-18" in text
    assert sync.sync_history(tmp_path, CUTOFF, archives=files)["added"] == 0
    candidate = discover_candidate(collection, "V", name, final.encode(), ConversionReport())
    assert candidate
    snapshot = tmp_path / "snapshot"
    (snapshot / "atti").mkdir(parents=True)
    (snapshot / candidate.repo_path).write_text(text)
    revisions = snapshot_revisions(
        [candidate], {}, tmp_path / "baseline", snapshot,
        {"coverage_date": "1970-01-01", "files": {"old": "old"}},
        {"coverage_date": str(CUTOFF), "files": {candidate.repo_path: "new"}},
        lambda *_: pytest.fail("unexpected fetch"), history_root=tmp_path,
    )
    assert len(revisions) == 1 and "Versione 1866-02-18" in revisions[0].markdown


def test_retroactive_baseline_requires_akn_evidence(tmp_path):
    from pathlib import Path
    from italia_corpus.history import _render

    template = (Path(__file__).parent / "fixtures/first_version.akn").read_text()
    xml = template.replace("1990-08-18", "1919-08-04").replace("1990-09-02", "1919-07-01")
    name = "1919-08-04_090G0294_VIGENZA_1919-07-01_V1.xml"
    path = tmp_path / "example-M.zip"
    with ZipFile(path, "w") as archive:
        archive.writestr(name, xml)
        archive.writestr("bad/" + name, xml.replace("1919-07-01", "1919-07-02"))
    assert _render((path, name, None))[4] == "1919-07-01"
    with pytest.raises(QualityGateError, match="Unverified"):
        _render((path, "bad/" + name, None))


def test_publish_history_pushes_in_batches_resumes_and_fails_closed(tmp_path, monkeypatch):
    from italia_corpus import config, runner
    from italia_corpus.git_ops import git as run_git

    work = tmp_path / "work"
    work.mkdir()
    for args in (
        ["init", "-b", "history"],
        ["config", "user.name", "Test"],
        ["config", "user.email", "test@example.com"],
    ):
        run_git(args, str(work))
    shas = []
    for idx in range(5):
        (work / "act.md").write_text(f"v{idx}\n", encoding="utf-8")
        run_git(["add", "act.md"], str(work))
        run_git(["commit", "-m", f"commit {idx}"], str(work))
        shas.append(run_git(["rev-parse", "HEAD"], str(work)).stdout.strip())

    history_root = tmp_path / "history"
    history_root.mkdir()
    run_git(["clone", "--bare", str(work), str(history_root / "history.git")], str(tmp_path))

    remote = tmp_path / "remote.git"
    run_git(["init", "--bare", "-b", "main", str(remote)], str(tmp_path))

    monkeypatch.setattr(runner, "PUBLISH_TARGET", "git")
    monkeypatch.setattr(config, "GIT_TARGET_URL", str(remote))
    monkeypatch.setattr(config, "GIT_TARGET_BRANCH", "main")
    monkeypatch.setattr(runner, "HISTORY_PUSH_BATCH", 2)
    monkeypatch.setattr(runner.time, "sleep", lambda _: None)

    pushed: list[str] = []
    real_git = runner.git
    flaked = {"done": False}

    def spy_git(args, cwd, *pos, **kw):
        if "push" in args:
            if not flaked["done"] and len(pushed) == 1:
                flaked["done"] = True
                raise RuntimeError("error: RPC failed; curl 92 HTTP/2 stream 5 CANCEL")
            pushed.append(args[-1])
        return real_git(args, cwd, *pos, **kw)

    monkeypatch.setattr(runner, "git", spy_git)
    runner._publish_history(history_root)
    # Initial push splits commit[0] first, then batches of 2: [0], [2], [4].
    assert pushed == [
        f"{shas[0]}:refs/heads/history",
        f"{shas[2]}:refs/heads/history",
        f"{shas[4]}:refs/heads/history",
    ]
    assert run_git(["rev-parse", "refs/heads/history"], str(remote)).stdout.strip() == shas[-1]

    # Second run is a clean no-op when remote is already at HEAD.
    pushed.clear()
    runner._publish_history(history_root)
    assert pushed == []

    # Diverged remote history fails closed (never force-pushed).
    diverged = tmp_path / "diverged"
    run_git(["clone", "-b", "history", str(remote), str(diverged)], str(tmp_path))
    run_git(["config", "user.name", "Test"], str(diverged))
    run_git(["config", "user.email", "test@example.com"], str(diverged))
    (diverged / "act.md").write_text("remote-only\n", encoding="utf-8")
    run_git(["add", "act.md"], str(diverged))
    run_git(["commit", "-m", "remote diverged"], str(diverged))
    run_git(["push", "origin", "history"], str(diverged))
    with pytest.raises(RuntimeError, match="rejected|non-fast-forward|fetch first"):
        runner._publish_history(history_root)


def test_prune_history_cache_removes_stale_editions_and_preserves_direct_xml(tmp_path):
    fingerprints = {"Codici-M": {"etag": "e1", "length": 100}}
    sources = {"Codici-M": "a" * 64}
    active_token = hashlib.sha256(
        json.dumps(fingerprints["Codici-M"], sort_keys=True).encode()
    ).hexdigest()
    current_edition = hashlib.sha256(
        json.dumps(sources, sort_keys=True).encode()
    ).hexdigest()

    active_arch = tmp_path / "archives" / active_token
    stale_arch = tmp_path / "archives" / ("0" * 64)
    active_arch.mkdir(parents=True)
    stale_arch.mkdir(parents=True)
    (active_arch / "Codici-M.zip").write_bytes(b"active")
    (stale_arch / "Codici-M.zip").write_bytes(b"stale-zip-bytes")

    direct_bytes = b"<akomaNtoso>verified-direct</akomaNtoso>"
    direct_sha = hashlib.sha256(direct_bytes).hexdigest()
    old_edition = tmp_path / "sources" / ("1" * 64)
    (old_edition / "subcol").mkdir(parents=True)
    (old_edition / "subcol" / "030U1398-2026-11-18.xml").write_bytes(direct_bytes)
    (old_edition / "unused.xml").write_bytes(b"unused")
    (tmp_path / "sources" / current_edition).mkdir(parents=True)

    with sqlite3.connect(tmp_path / "history.sqlite") as db:
        db.execute("CREATE TABLE versions (archive TEXT, member TEXT, source_sha256 TEXT)")
        db.execute(
            "INSERT INTO versions VALUES ('direct', '030U1398-2026-11-18.xml', ?)",
            (direct_sha,),
        )
        removed_arch, removed_src, reclaimed = sync._prune_history_cache(
            tmp_path, db, fingerprints, sources
        )
        assert removed_arch == 1
        assert removed_src == 1
        assert reclaimed > 0
        assert (active_arch / "Codici-M.zip").is_file()
        assert not stale_arch.exists()
        assert not old_edition.exists()
        preserved = tmp_path / "sources" / current_edition / "030U1398-2026-11-18.xml"
        assert preserved.read_bytes() == direct_bytes

        # If a referenced direct XML is missing everywhere, older source dirs are not pruned.
        other_old = tmp_path / "sources" / ("2" * 64)
        other_old.mkdir(parents=True)
        (other_old / "other.xml").write_bytes(b"other")
        db.execute(
            "INSERT INTO versions VALUES ('direct', 'missing.xml', ?)",
            ("f" * 64,),
        )
        removed_arch2, removed_src2, _ = sync._prune_history_cache(
            tmp_path, db, fingerprints, sources
        )
        assert removed_arch2 == 0
        assert removed_src2 == 0
        assert other_old.is_dir()


def test_pinned_review_restores_verified_text_against_regressed_reexport(tmp_path):
    """A regressed re-export keeps publishing the verified text, re-pinned each cycle."""
    archives(tmp_path)
    files = inputs(tmp_path)
    first = sync.sync_history(tmp_path, CUTOFF, archives=files)
    key = "060A0001/2020-01-01/versione"
    old_record = json.loads((tmp_path / "state.json").read_text())["events"][key]

    for kind in ("M", "V"):
        rewrite(
            files["Codici"][kind],
            lambda name, xml: xml.replace(b"Ultimo testo", b"Ultimo testo revocato")
            if "060A0001" in name and "2020-01-01" in name
            else xml,
        )

    from italia_corpus.akn import body_to_markdown, parse_akn_xml
    from italia_corpus.history_review import REVIEWED_RENDITIONS, RenditionReview, wording_sha256
    from italia_corpus.history_sync import _committed_markdown
    from italia_corpus.refs import RefContext

    parent = git(tmp_path, "rev-parse", "--verify", "--quiet", sync.REF)
    committed = _committed_markdown(
        str(tmp_path / "history.git"), parent, "060A0001", "2020-01-01", "versione", {}
    )
    assert committed
    with ZipFile(files["Codici"]["M"]) as archive:
        member = [n for n in archive.namelist() if "060A0001" in n and "2020-01-01" in n][0]
        drifted, _ = body_to_markdown(
            parse_akn_xml(archive.read(member).decode()),
            RefContext({}, "atti/060A0001.md"),
            historical=True,
        )
    REVIEWED_RENDITIONS[key] = RenditionReview(
        previous_wording_sha256=wording_sha256(committed),
        wording_sha256=wording_sha256("---\n---\n" + drifted),
        expires=date.max,
        reason="Re-export regredito; l'export diretto coincide con il testo verificato.",
        mode="pin",
    )
    try:
        pinned = sync.sync_history(tmp_path, CUTOFF, archives=files)
        # The undrifted 2020-02-01 rendition becomes a distinct version event.
        assert pinned["added"] == 1
        assert pinned["verified_rendition_reconciliations"][key]["body_sha256"] == old_record[1]
        state_pinned = json.loads((tmp_path / "state.json").read_text())["events"][key]
        assert state_pinned[1] == old_record[1]
        with sqlite3.connect(tmp_path / "history.sqlite") as db:
            live = db.execute(
                "SELECT COALESCE(v.markdown, b.data) FROM versions v "
                "LEFT JOIN markdown_blobs b ON b.sha256 = v.markdown_sha256 "
                "WHERE v.body_sha256=? AND v.code='060A0001'",
                (old_record[1],),
            ).fetchall()
        from italia_corpus.history import decompress_markdown_blob
        assert committed.encode() in [decompress_markdown_blob(m) for (m,) in live]
        # A steady re-run re-pins the same row without changes.
        steady = sync.sync_history(tmp_path, CUTOFF, archives=files)
        assert steady["added"] == 0 and steady["head"] != first["head"]
    finally:
        REVIEWED_RENDITIONS.clear()


def test_pinned_review_keeps_overlapping_collections_consistent(tmp_path, monkeypatch):
    """Pinning a regressed re-export updates every overlapping collection and survives splits."""
    archives(tmp_path)
    files = inputs(tmp_path)
    other_key = sync._key("Leggi")
    files["Leggi"] = {}
    for kind, src in files["Codici"].items():
        dst = tmp_path / f"{other_key}-{kind}.zip"
        dst.write_bytes(src.read_bytes())
        files["Leggi"][kind] = dst

    first = sync.sync_history(tmp_path, CUTOFF, archives=files)
    key = "060A0001/2020-01-01/versione"
    old_record = json.loads((tmp_path / "state.json").read_text())["events"][key]

    for collection in ("Codici", "Leggi"):
        for kind in ("M", "V"):
            rewrite(
                files[collection][kind],
                lambda name, xml: xml.replace(b"Ultimo testo", b"Ultimo testo revocato")
                if "060A0001" in name and "2020-01-01" in name
                else xml,
            )

    from italia_corpus.akn import body_to_markdown, parse_akn_xml
    from italia_corpus.history_review import REVIEWED_RENDITIONS, RenditionReview, wording_sha256
    from italia_corpus.history_sync import _committed_markdown
    from italia_corpus.refs import RefContext

    parent = git(tmp_path, "rev-parse", "--verify", "--quiet", sync.REF)
    committed = _committed_markdown(
        str(tmp_path / "history.git"), parent, "060A0001", "2020-01-01", "versione", {}
    )
    assert committed
    with ZipFile(files["Codici"]["M"]) as archive:
        member = [n for n in archive.namelist() if "060A0001" in n and "2020-01-01" in n][0]
        drifted, _ = body_to_markdown(
            parse_akn_xml(archive.read(member).decode()),
            RefContext({}, "atti/060A0001.md"),
            historical=True,
        )
    review = RenditionReview(
        previous_wording_sha256=wording_sha256(committed),
        wording_sha256=wording_sha256("---\n---\n" + drifted),
        expires=date.max,
        reason="Re-export regredito su piu collezioni.",
        mode="pin",
    )
    monkeypatch.setitem(REVIEWED_RENDITIONS, key, review)

    pinned = sync.sync_history(tmp_path, CUTOFF, archives=files)
    assert pinned["verified_rendition_reconciliations"][key]["body_sha256"] == old_record[1]
    with sqlite3.connect(tmp_path / "history.sqlite") as db:
        rows = db.execute(
            "SELECT archive, body_sha256 FROM versions "
            "WHERE code='060A0001' AND day='2020-01-01' AND event='versione' "
            "AND archive LIKE '%-M'"
        ).fetchall()
    assert len(rows) == 2
    assert all(body == old_record[1] for _, body in rows)

    # Re-indexing only Leggi-M restores the unpinned regressed text in Leggi-M while
    # Codici-M stays pinned. Overlap resolution must select the pinned verified row.
    rewrite(
        files["Leggi"]["M"],
        lambda name, xml: xml + b"\n" if "060A0001" in name and "2020-01-01" in name else xml,
    )
    split = sync.sync_history(tmp_path, CUTOFF, archives=files)
    assert split["added"] == 0 and split["head"] != first["head"]
    (decision,) = split["overlap_reconciliations"]["060A0001"]["2020-01-01"]
    assert decision["class"] == "testo_fissato"
    assert decision["selected"] == "Codici"
    assert decision["expires"] == date.max.isoformat()

    # An expired pin or an unreviewed divergent text stays fail-closed.
    monkeypatch.setitem(
        REVIEWED_RENDITIONS,
        key,
        RenditionReview(
            previous_wording_sha256=review.previous_wording_sha256,
            wording_sha256=review.wording_sha256,
            expires=date.min,
            reason=review.reason,
            mode="pin",
        ),
    )
    with pytest.raises(QualityGateError, match="Conflicting collections"):
        sync.sync_history(tmp_path, CUTOFF, archives=files)

    monkeypatch.setitem(REVIEWED_RENDITIONS, key, review)
    rewrite(
        files["Leggi"]["M"],
        lambda name, xml: xml.replace(b"Ultimo testo revocato", b"Testo non revisionato")
        if "060A0001" in name and "2020-01-01" in name
        else xml,
    )
    with pytest.raises(QualityGateError, match="Conflicting collections"):
        sync.sync_history(tmp_path, CUTOFF, archives=files)


def test_adopted_review_reconciles_overlapping_collections(tmp_path, monkeypatch):
    """An audited adopt review reconciles a refreshed collection against an unrefreshed one."""
    archives(tmp_path)
    files = inputs(tmp_path)
    other_key = sync._key("Leggi")
    files["Leggi"] = {}
    for kind, src in files["Codici"].items():
        dst = tmp_path / f"{other_key}-{kind}.zip"
        dst.write_bytes(src.read_bytes())
        files["Leggi"][kind] = dst

    first = sync.sync_history(tmp_path, CUTOFF, archives=files)
    key = "060A0001/2020-01-01/versione"
    old_record = json.loads((tmp_path / "state.json").read_text())["events"][key]

    # Only Leggi refreshes to the corrected rendition; Codici keeps the earlier text.
    for kind in ("M", "V"):
        rewrite(
            files["Leggi"][kind],
            lambda name, xml: xml.replace(b"Ultimo testo", b"Ultimo testo corretto")
            if "060A0001" in name and "2020-01-01" in name
            else xml,
        )

    from italia_corpus.akn import body_to_markdown, parse_akn_xml
    from italia_corpus.history_review import REVIEWED_RENDITIONS, RenditionReview, wording_sha256
    from italia_corpus.history_sync import _committed_markdown
    from italia_corpus.refs import RefContext

    parent = git(tmp_path, "rev-parse", "--verify", "--quiet", sync.REF)
    committed = _committed_markdown(
        str(tmp_path / "history.git"), parent, "060A0001", "2020-01-01", "versione", {}
    )
    assert committed
    with ZipFile(files["Leggi"]["M"]) as archive:
        member = [n for n in archive.namelist() if "060A0001" in n and "2020-01-01" in n][0]
        adopted_body, _ = body_to_markdown(
            parse_akn_xml(archive.read(member).decode()),
            RefContext({}, "atti/060A0001.md"),
            historical=True,
        )
    review = RenditionReview(
        previous_wording_sha256=wording_sha256(committed),
        wording_sha256=wording_sha256("---\n---\n" + adopted_body),
        expires=date.max,
        reason="Aggiornamento di V confermato dall'export diretto.",
        mode="adopt",
    )
    monkeypatch.setitem(REVIEWED_RENDITIONS, key, review)

    adopted = sync.sync_history(tmp_path, CUTOFF, archives=files)
    # The undrifted 2020-02-01 rendition becomes a distinct version event.
    assert adopted["added"] == 1 and adopted["head"] != first["head"]
    (decision,) = adopted["overlap_reconciliations"]["060A0001"]["2020-01-01"]
    assert decision["class"] == "resa_adottata"
    assert decision["selected"] == "Leggi"
    assert decision["expires"] == date.max.isoformat()
    assert adopted["verified_rendition_reconciliations"][key]["previous_body_sha256"] == old_record[1]
    assert adopted["verified_rendition_reconciliations"][key]["body_sha256"] != old_record[1]

    # A steady re-run keeps reconciling the split without adding commits.
    steady = sync.sync_history(tmp_path, CUTOFF, archives=files)
    assert steady["added"] == 0 and steady["head"] == adopted["head"]

    # An expired adopt review or an unreviewed divergent text stays fail-closed.
    monkeypatch.setitem(
        REVIEWED_RENDITIONS,
        key,
        RenditionReview(
            previous_wording_sha256=review.previous_wording_sha256,
            wording_sha256=review.wording_sha256,
            expires=date.min,
            reason=review.reason,
            mode="adopt",
        ),
    )
    with pytest.raises(QualityGateError, match="Conflicting collections"):
        sync.sync_history(tmp_path, CUTOFF, archives=files)

    monkeypatch.setitem(REVIEWED_RENDITIONS, key, review)
    rewrite(
        files["Leggi"]["M"],
        lambda name, xml: xml.replace(b"Ultimo testo corretto", b"Testo non revisionato")
        if "060A0001" in name and "2020-01-01" in name
        else xml,
    )
    with pytest.raises(QualityGateError, match="Conflicting collections"):
        sync.sync_history(tmp_path, CUTOFF, archives=files)


def test_wording_identical_reexport_reconciles_without_rewriting_history(tmp_path):
    """Normattiva may reflow preamble paragraphs when regenerating an act's ZIP."""
    archives(tmp_path)
    files = inputs(tmp_path)
    split_preamble = (
        b"<preamble><p>Sulla proposta dei Ministri;</p>"
        b'<formula name="formulaFinalePreambolo"><p>Emana il seguente decreto:</p></formula>'
        b"</preamble><body>"
    )
    merged_preamble = (
        b'<preamble><formula name="formulaFinalePreambolo">'
        b"<p>Sulla proposta dei Ministri; Emana il seguente decreto:</p>"
        b"</formula></preamble><body>"
    )
    reworded_preamble = merged_preamble.replace(b"seguente", b"presente")

    for kind in ("M", "V"):
        rewrite(
            files["Codici"][kind],
            lambda name, xml: xml.replace(b"<body>", split_preamble)
            if "060A0001" in name and ("2020-" in name or "2025-" in name)
            else xml,
        )

    first = sync.sync_history(tmp_path, CUTOFF, archives=files)
    key = "060A0001/2020-01-01/versione"
    state_before = json.loads((tmp_path / "state.json").read_text())
    old_record = state_before["events"][key]

    for kind in ("M", "V"):
        rewrite(
            files["Codici"][kind],
            lambda name, xml: xml.replace(split_preamble, merged_preamble)
            if "060A0001" in name and ("2020-" in name or "2025-" in name)
            else xml,
        )

    reconciled = sync.sync_history(tmp_path, CUTOFF, archives=files)
    assert reconciled["added"] == 0
    assert reconciled["head"] == first["head"]
    assert git(tmp_path, "rev-parse", "HEAD") == first["head"]
    assert key in reconciled["verified_rendition_reconciliations"]
    assert reconciled["verified_rendition_reconciliations"][key]["previous_body_sha256"] == (
        old_record[1]
    )

    state_after = json.loads((tmp_path / "state.json").read_text())
    new_record = state_after["events"][key]
    assert new_record[0] == old_record[0]
    assert new_record[1] != old_record[1]
    assert new_record[2] != old_record[2]
    # The updated digest must resolve in history.sqlite for downstream snapshot reconciliation.
    with sqlite3.connect(tmp_path / "history.sqlite") as db:
        live = db.execute(
            "SELECT body_sha256 FROM versions WHERE markdown_sha256=?", (new_record[2],)
        ).fetchone()
    assert live == (new_record[1],)

    # A follow-up run with no further upstream changes succeeds cleanly, and a
    # subsequent re-indexed edition with the same text needs no reconciliation.
    steady = sync.sync_history(tmp_path, CUTOFF, archives=files)
    assert steady["added"] == 0
    assert steady["head"] == first["head"]
    with ZipFile(files["Codici"]["M"], "a") as archive:
        archive.comment = b"refreshed edition with same XML members"
    refreshed = sync.sync_history(tmp_path, CUTOFF, archives=files)
    assert refreshed["added"] == 0
    assert refreshed["head"] == first["head"]
    assert "verified_rendition_reconciliations" not in refreshed

    # Any substantive wording change against the immutable Git commit still fails closed.
    for kind in ("M", "V"):
        rewrite(
            files["Codici"][kind],
            lambda name, xml: xml.replace(merged_preamble, reworded_preamble)
            if "060A0001" in name and ("2020-" in name or "2025-" in name)
            else xml,
        )
    with pytest.raises(QualityGateError, match=f"Previously verified text changed: {key}"):
        sync.sync_history(tmp_path, CUTOFF, archives=files)
    assert git(tmp_path, "rev-parse", "HEAD") == first["head"]

    # An individually audited wording change is adopted once, with both wording
    # digests pinned: the committed text and the new rendition must match exactly.
    from italia_corpus.history_review import REVIEWED_RENDITIONS, RenditionReview, wording_sha256
    from italia_corpus.history_sync import _committed_markdown

    parent = git(tmp_path, "rev-parse", "--verify", "--quiet", sync.REF)
    committed = _committed_markdown(
        str(tmp_path / "history.git"), parent, "060A0001", "2020-01-01", "versione", {}
    )
    assert committed
    with sqlite3.connect(tmp_path / "history.sqlite") as db:
        rows = db.execute(
            "SELECT v.body_sha256, COALESCE(v.markdown, b.data) FROM versions v "
            "LEFT JOIN markdown_blobs b ON b.sha256 = v.markdown_sha256 "
            "WHERE v.code='060A0001' AND v.day='2020-01-01' AND v.event='versione'"
        ).fetchall()
    from italia_corpus.history import decompress_markdown_blob
    new_body, new_blob = next((b, m) for b, m in rows if b != old_record[1])
    new_wording = wording_sha256(decompress_markdown_blob(new_blob).decode())

    # A review pinned to a different previous wording does not adopt anything.
    REVIEWED_RENDITIONS[key] = RenditionReview(
        previous_wording_sha256="0" * 64,
        wording_sha256=new_wording,
        expires=date.max,
        reason="stale review",
    )
    with pytest.raises(QualityGateError, match=f"Previously verified text changed: {key}"):
        sync.sync_history(tmp_path, CUTOFF, archives=files)
    REVIEWED_RENDITIONS.clear()

    REVIEWED_RENDITIONS[key] = RenditionReview(
        previous_wording_sha256=wording_sha256(committed),
        wording_sha256=new_wording,
        expires=date.max,
        reason="Re-export with audited wording replacement",
    )
    try:
        adopted = sync.sync_history(tmp_path, CUTOFF, archives=files)
        assert adopted["added"] == 0
        assert adopted["verified_rendition_reconciliations"][key]["reviewed_rendition"] == (
            "Re-export with audited wording replacement"
        )
        adopted_record = json.loads((tmp_path / "state.json").read_text())["events"][key]
        assert adopted_record[1] == new_body
    finally:
        REVIEWED_RENDITIONS.clear()


def test_unresolved_direct_export_logs_source_digests_and_fails_closed(tmp_path, caplog):
    archives(tmp_path)
    files = inputs(tmp_path)
    with ZipFile(files["Codici"]["M"]) as archive:
        multi = archive.read(next(n for n in archive.namelist() if "090A0002_VIGENZA_2020-02" in n))
    with ZipFile(files["Codici"]["V"]) as archive:
        current = archive.read(next(n for n in archive.namelist() if "090A0002" in n))
    edited = current.replace(b"Ultimo testo", b"Resa vigente")
    direct = current.replace(b"Ultimo testo", b"Resa diretta non revisionata")
    for day in ("2020-02-01", str(CUTOFF)):
        (tmp_path / f"sources/090A0002-{day}.xml").write_bytes(direct)
    rewrite(files["Codici"]["V"], lambda n, xml: edited if "090A0002" in n else xml)

    with caplog.at_level("WARNING", logger="italia_corpus"):
        with pytest.raises(QualityGateError, match="Unresolved Normattiva history"):
            sync.sync_history(tmp_path, CUTOFF, archives=files)

    expected = (
        f"M={hashlib.sha256(multi).hexdigest()} "
        f"V={hashlib.sha256(edited).hexdigest()} "
        f"direct={[hashlib.sha256(direct).hexdigest()]}"
    )
    assert any(expected in record.getMessage() for record in caplog.records)


def test_097g0273_december_2026_direct_export_review_is_pinned():
    from italia_corpus.history_review import CURRENT_EXCEPTIONS

    m_sha = "9585bfcfc2f1f8745d73fb9a0972421a556ad4418e7181d23854ca9849adbd29"
    v_sha = "e0c46702307eb19fb0931a34991f43ebcd4890607ceb1dcc7b839487e5179f42"
    direct_sha = "db7663b6a178bea91bcc8e1ae42d93ceb6a0ad12c0d10e9e1ff5d858fc13d39b"
    review = CURRENT_EXCEPTIONS[(m_sha, v_sha, direct_sha)]
    assert review["selected"] == "M"
    assert "expires" not in review
    assert "097G0273" in review["reason"]


def test_verified_history_reconciles_punctuation_spacing_reexport(tmp_path):
    """Normattiva re-exports that fix spacing next to punctuation (e.g. ')).I' -> ')). I') reconcile."""
    archives(tmp_path)
    files = inputs(tmp_path)
    tight = (
        b'<preamble><p>Testo <ins eId="ins_1">((modificato))</ins>.I sistemi devono.</p>'
        b"</preamble><body>"
    )
    spaced = (
        b'<preamble><p>Testo <ins eId="ins_1">((modificato))</ins>. I sistemi devono.</p>'
        b"</preamble><body>"
    )
    altered_punct = (
        b'<preamble><p>Testo <ins eId="ins_1">((modificato))</ins>; I sistemi devono.</p>'
        b"</preamble><body>"
    )

    for kind in ("M", "V"):
        rewrite(
            files["Codici"][kind],
            lambda name, xml: xml.replace(b"<body>", tight)
            if "060A0001" in name and ("2020-" in name or "2025-" in name)
            else xml,
        )

    first = sync.sync_history(tmp_path, CUTOFF, archives=files)
    key = "060A0001/2020-01-01/versione"

    for kind in ("M", "V"):
        rewrite(
            files["Codici"][kind],
            lambda name, xml: xml.replace(tight, spaced)
            if "060A0001" in name and ("2020-" in name or "2025-" in name)
            else xml,
        )

    reconciled = sync.sync_history(tmp_path, CUTOFF, archives=files)
    assert reconciled["added"] == 0
    assert reconciled["head"] == first["head"]
    assert git(tmp_path, "rev-parse", "HEAD") == first["head"]
    assert key in reconciled["verified_rendition_reconciliations"]

    for kind in ("M", "V"):
        rewrite(
            files["Codici"][kind],
            lambda name, xml: xml.replace(spaced, altered_punct)
            if "060A0001" in name and ("2020-" in name or "2025-" in name)
            else xml,
        )

    with pytest.raises(QualityGateError, match=f"Previously verified text changed: {key}"):
        sync.sync_history(tmp_path, CUTOFF, archives=files)
    assert git(tmp_path, "rev-parse", "HEAD") == first["head"]


def test_discover_probes_omitted_verified_archive_and_fails_closed_when_unreachable(
    monkeypatch, tmp_path
):
    import requests

    (tmp_path / "report.json").write_text(
        json.dumps(
            {
                "collections": {"DL decaduti": {"formats": "MOV", "acts": {}}},
                "sources": {
                    f"{sync._key('DL decaduti')}-M": "m-sha",
                    f"{sync._key('DL decaduti')}-O": "o-sha",
                    f"{sync._key('DL decaduti')}-V": "v-sha",
                },
                "fingerprints": {
                    f"{sync._key('DL decaduti')}-V": {
                        "format": "V",
                        "numero_atti": 1700,
                        "etag": "old-v",
                        "length": 123,
                    }
                },
            }
        )
    )
    catalog = [
        {"nomeCollezione": "DL decaduti", "formatoCollezione": "M", "numeroAtti": 1735},
        {"nomeCollezione": "DL decaduti", "formatoCollezione": "O", "numeroAtti": 1735},
    ]
    monkeypatch.setattr(sync, "fetch_predefined_collections", lambda: catalog)

    def fake_download(params, target, _dest, **_kwargs):
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(b"x" * 10)

    monkeypatch.setattr(sync, "_download", fake_download)

    # Case 1: direct probe succeeds with reliable ETag + length -> recovered with live numeroAtti.
    def probe_ok(row, _session):
        kind = row["formatoCollezione"]
        return {
            "format": kind,
            "numero_atti": int(row["numeroAtti"]),
            "etag": f"etag-{kind}",
            "length": 10,
        }

    monkeypatch.setattr(sync, "_collection_fingerprint", probe_ok)
    paths, inventory = sync._discover(tmp_path, set())
    v_key = f"{sync._key('DL decaduti')}-V"
    assert set(paths["DL decaduti"]) == {"M", "O", "V"}
    assert inventory[v_key] == {
        "format": "V",
        "numero_atti": 1735,
        "etag": "etag-V",
        "length": 10,
    }

    # Case 2: direct probe fails (404 / network error) -> stays absent so missing-archive gate fails.
    def probe_missing(row, _session):
        if row["formatoCollezione"] == "V":
            raise requests.HTTPError("404 Not Found")
        return probe_ok(row, _session)

    monkeypatch.setattr(sync, "_collection_fingerprint", probe_missing)
    paths, inventory = sync._discover(tmp_path, set())
    assert set(paths["DL decaduti"]) == {"M", "O"}
    assert v_key not in inventory

    # Case 3: direct probe returns unreliable fingerprint (no ETag/length) -> stays absent.
    def probe_unreliable(row, _session):
        if row["formatoCollezione"] == "V":
            return {"format": "V", "numero_atti": 1735, "etag": "", "length": 0}
        return probe_ok(row, _session)

    monkeypatch.setattr(sync, "_collection_fingerprint", probe_unreliable)
    paths, inventory = sync._discover(tmp_path, set())
    assert set(paths["DL decaduti"]) == {"M", "O"}
    assert v_key not in inventory


@pytest.mark.parametrize("current_text", [b"Testo precedente", b"Ultimo  testo"])
def test_confirm_latest_resolves_wording_equivalent_direct_export(tmp_path, current_text):
    """Direct export differing from M only in whitespace/punctuation spacing resolves to M."""
    archives(tmp_path)
    files = inputs(tmp_path)
    with ZipFile(files["Codici"]["M"]) as archive:
        multi = archive.read(
            next(n for n in archive.namelist() if "090A0002_VIGENZA_2020-02" in n)
        )
    with ZipFile(files["Codici"]["V"]) as archive:
        current = archive.read(next(n for n in archive.namelist() if "090A0002" in n))
    stale_v = current.replace(b"Ultimo testo", current_text)
    spaced_direct = multi.replace(b"Ultimo testo", b"Ultimo   testo")
    for day in ("2020-02-01", str(CUTOFF)):
        (tmp_path / f"sources/090A0002-{day}.xml").write_bytes(spaced_direct)
    rewrite(files["Codici"]["V"], lambda n, xml: stale_v if "090A0002" in n else xml)

    result = sync.sync_history(tmp_path, CUTOFF, archives=files)
    resolution = result["collections"]["Codici"]["acts"]["090A0002"]["resolution"]
    assert resolution["selected"] == "M"
    assert resolution["difference"] == "wording rendition"
    assert "Ultimo testo" in git(tmp_path, "show", "HEAD:atti/090A0002.md")


def test_confirm_latest_applies_current_exception_when_day_equals_until(tmp_path, monkeypatch):
    """A version entering into force on `until` produces one direct export and still matches."""
    from italia_corpus import history

    archives(tmp_path)
    files = inputs(tmp_path)
    same_day = date(2020, 2, 1)
    with ZipFile(files["Codici"]["M"]) as archive:
        multi = archive.read(
            next(n for n in archive.namelist() if "090A0002_VIGENZA_2020-02" in n)
        )
    with ZipFile(files["Codici"]["V"]) as archive:
        rows = [(name, archive.read(name)) for name in archive.namelist()]
        current = dict(rows)[next(n for n, _ in rows if "090A0002" in n)]
    stale_v = current.replace(b"Ultimo testo", b"Testo precedente")
    direct = multi.replace(b"Ultimo testo", b"Ultimo testo;")
    (tmp_path / f"sources/090A0002-{same_day}.xml").write_bytes(direct)
    # Set V's latest date <= same_day so compare_current is active on same_day.
    with ZipFile(files["Codici"]["V"], "w") as updated:
        for name, xml in rows:
            renamed = name.replace("VIGENZA_2025-01-01", "VIGENZA_2020-01-01")
            updated.writestr(renamed, stale_v if "090A0002" in name else xml)

    key = tuple(hashlib.sha256(xml).hexdigest() for xml in (multi, stale_v, direct))
    review = {"reason": "Punctuation diff on entry day", "expires": date.max.isoformat(), "selected": "M"}
    monkeypatch.setitem(history.CURRENT_EXCEPTIONS, key, review)

    result = sync.sync_history(tmp_path, same_day, archives=files)
    resolution = result["collections"]["Codici"]["acts"]["090A0002"]["resolution"]
    assert resolution["selected"] == "M"
    assert resolution["review"] == review
    assert list(resolution["direct"]) == [f"090A0002-{same_day}.xml"]


def test_december_24_2026_direct_export_reviews_are_pinned():
    from italia_corpus.history_review import CURRENT_EXCEPTIONS

    expected = [
        (
            "005G0104",
            "5c377c15c5185001c92d0b6ab63422a2db403558ed36b5ffd7578305b29b8dbd",
            "12348b9f67d7006dddd72ebf885cfe2670fc9ef907853ba8a0d5f315ff705803",
            "ca36a2fc70eb5047580e5802e44ba49b28d584a124208ef8a8c95f04b5266de5",
        ),
        (
            "004G0131",
            "505c809f1db9e127c32d3eab57695b8d9120253a00b0c27c33d700d5115a4075",
            "fe31399cf627f8714a2dd4af01e861c130bcebdb0c84f690d9359a8aef5e376b",
            "2a3472e6afbc9196f021f6f82bbd5795a08f5e9a6680528264a5ae4f8eb3d8fa",
        ),
        (
            "17G00222",
            "6e103c5805d4e7096c6f4ca009380c76bc2a1093b0af4ef1f24d8fbd24d4c34b",
            "fd48888acca0209a15cc0c18fed849b91685e6f35d1cebfcdd318b6886b11ff9",
            "1d3dca7a9beb667f62bcbff9a92daeee9c5c2e65f9c6d1fcffe4a432b9dc0876",
        ),
    ]
    for code, m_sha, v_sha, direct_sha in expected:
        if code != "005G0104":
            # V has caught up. The former exceptions must not mask a regression.
            assert (m_sha, v_sha, direct_sha) not in CURRENT_EXCEPTIONS
            continue
        review = CURRENT_EXCEPTIONS[(m_sha, v_sha, direct_sha)]
        assert review["selected"] == "M"
        assert "expires" not in review
        assert code in review["reason"]


def test_history_review_content_pins_have_no_calendar_expiry():
    from italia_corpus import history_review as hr

    for table in (hr.CATALOG_EXCEPTIONS, hr.INVENTORY_EXCEPTIONS, hr.REVIEWED_RENDITIONS, hr.OVERLAP_EXCEPTIONS):
        assert all(entry.expires is None for entry in table.values())
    for table in (hr.CURRENT_EXCEPTIONS, hr.REVIEWED_EXCEPTIONS):
        assert all(not entry.get("expires") for entry in table.values())


def test_history_sync_incremental_member_diff_and_compact_report(tmp_path, monkeypatch):
    import gzip

    archives(tmp_path)
    files = inputs(tmp_path)
    first = sync.sync_history(tmp_path, CUTOFF, archives=files)

    # On-disk report.json omits bulky per-act dict, written instead to report-acts.json.gz.
    disk_report = json.loads((tmp_path / "report.json").read_text(encoding="utf-8"))
    assert "acts" not in disk_report["collections"]["Codici"]
    assert disk_report["collections"]["Codici"]["act_count"] == len(
        first["collections"]["Codici"]["acts"]
    )
    acts_gz = tmp_path / "report-acts.json.gz"
    assert acts_gz.is_file()
    saved_acts = json.loads(gzip.decompress(acts_gz.read_bytes()).decode("utf-8"))
    assert set(saved_acts["Codici"]) == set(first["collections"]["Codici"]["acts"])

    # Modify a single member in Codici-M and verify incremental indexing re-renders ONLY that member
    # (every other member keeps its original versions.rowid untouched).
    with sqlite3.connect(tmp_path / "history.sqlite") as db:
        before_rowids = dict(
            db.execute("SELECT member, rowid FROM versions WHERE archive='Codici-M'").fetchall()
        )
    target_member = next(
        name for name in ZipFile(files["Codici"]["M"]).namelist()
        if "090A0002" in name and "2020-02-01" in name
    )
    rewrite(
        files["Codici"]["M"],
        lambda name, xml: xml.replace(b"Ultimo testo", b"Ultimo testo") + b"\n"
        if name == target_member else xml,
    )
    sync.sync_history(tmp_path, CUTOFF, archives=files, workers=1)
    with sqlite3.connect(tmp_path / "history.sqlite") as db:
        after_rowids = dict(
            db.execute("SELECT member, rowid FROM versions WHERE archive='Codici-M'").fetchall()
        )
    assert set(before_rowids) == set(after_rowids)
    changed_rowids = [m for m in before_rowids if before_rowids[m] != after_rowids[m]]
    assert changed_rowids == [target_member]


def test_direct_overlap_checks_every_section_and_unique_context():
    def text(a, b):
        return f'<a id="a"></a>\n{a}\n<a id="b"></a>\n{b}'

    check = sync._confirmed_sections
    first, second = text("uno", "due"), text("tre", "quattro")
    assert check(first, second, first) == 0
    assert check(first, second, second) == 1
    assert check(first, second, text("uno", "quattro")) is None
    assert check(first, second, first.replace('id="a"', 'id="c"')) is None
    assert check(first, first, second) is None
    # An unrelated heading can be spelled differently in the direct export.
    assert check(first, text("tre", "due"), first.replace('id="b"', 'id="c"')) == 0
    assert check(first, text("tre", "due"), first.replace('id="b"', 'id="a"')) is None
    before, after = "A" * 30, "B" * 30
    left, right = before + "1" + after, before + "2" + after
    assert check(text(left, "x"), text(right, "x"), text("nota: " + left, "y")) == 0
    assert check(text(left, "x"), text(right, "x"), text(left + before, "y")) is None
    assert check(text(left, "x"), text(right, "x"), text(before + "3" + after, "x")) is None


@pytest.mark.parametrize("change", ["winner", "evidence", "source", "identity"])
def test_direct_overlap_verifies_cached_arbitration(tmp_path, monkeypatch, change):
    archives(tmp_path)
    files = inputs(tmp_path)
    other = tmp_path / f"{sync._key('Leggi')}-M.zip"
    other.write_bytes(files["Codici"]["M"].read_bytes())
    rewrite(other, lambda n, xml: xml.replace(b"Ultimo testo", b"Testo divergente")
            if "090A0002" in n else xml)
    files["Leggi"] = {"M": other}
    day = "2020-01-01"
    with sqlite3.connect(tmp_path / "history.sqlite") as db:
        sync._index(db, files, {}, 1)
        rows = [db.execute(
            "SELECT urn,code,publication,archive,source_sha256,body_sha256,member FROM versions"
            " WHERE archive=? AND code='090A0002' AND day=?", (archive, day),
        ).fetchone() for archive in ("Codici-M", other.stem)]
        a, b = rows
        pin = overlap_digest((a[:3], day, a[3:6], b[3:6]))
        with ZipFile(files["Codici"]["M"]) as archive:
            xml = archive.read(a[6])
        path = tmp_path / "sources/overlaps/090A0002-2020-01-01.xml"
        path.parent.mkdir()
        path.write_bytes(xml)
        monkeypatch.setitem(sync.DIRECT_OVERLAPS, "090A0002", {sync._arbitration_digest([(pin, a[4])])})

        def plan(previous=None):
            return sync._plan(db, files, CUTOFF, tmp_path / "sources", False, {}, {}, previous)[1]

        if change == "identity":
            path.write_bytes(xml.replace(b"090A0002", b"090A0003"))
            with pytest.raises(QualityGateError, match="identity mismatch"):
                plan()
            return
        previous = plan()["overlap_reconciliations"]
        (decision,) = previous["090A0002"][day]
        assert decision["class"] == "export_akn"
        assert decision["selected"] == "Codici"
        path.unlink()
        assert plan(previous)["overlap_reconciliations"] == previous
        if change == "winner":
            decision["selected"] = "Leggi"
        elif change == "evidence":
            decision["evidence_sha256"] = "0" * 64
        else:
            db.execute("UPDATE versions SET body_sha256='changed' WHERE archive=?", (other.stem,))
        with pytest.raises(QualityGateError, match="Unreviewed overlap"):
            plan(previous)


def test_catalog_requires_the_reviewed_empty_directory(tmp_path, monkeypatch):
    archives(tmp_path)
    path = inputs(tmp_path)["Codici"]["O"]
    files = {"Codici": {"O": path}}
    monkeypatch.setitem(
        sync.CATALOG_EXCEPTIONS, ("Codici", "O"),
        CatalogException(1, 2, None, "Missing XML", frozenset({"atto/"})),
    )
    with ZipFile(path, "a") as source:
        source.writestr("atto/", b"")
    with sqlite3.connect(tmp_path / "history.sqlite") as db:
        sync._index(db, files, {}, 1)

        def plan():
            return sync._plan(db, files, CUTOFF, tmp_path, False, {"Codici-O": {"numero_atti": 3}}, {})

        _, report = plan()
        assert report["catalog_exceptions"]["Codici-O"]["empty_directories"] == ["atto/"]
        with ZipFile(path, "a") as source:
            source.writestr("altro/", b"")
        with pytest.raises(QualityGateError, match="expected 3 acts"):
            plan()


def test_rebuilds_v3_plan_even_before_its_review_expires(tmp_path):
    archives(tmp_path)
    files = inputs(tmp_path)
    with sqlite3.connect(tmp_path / "history.sqlite") as db:
        sync._index(db, files, {}, 1)
        args = (db, files, CUTOFF, tmp_path / "sources", False, {})
        events, report = sync._plan(*args, {})
        saved = json.loads(db.execute("SELECT plan FROM plans WHERE name='Codici'").fetchone()[0])
        saved.update(version=3, events=[])
        saved["details"]["review_expires"] = date.max.isoformat()
        db.execute("UPDATE plans SET plan=? WHERE name='Codici'", (json.dumps(saved),))

        rebuilt, refreshed = sync._plan(*args, {})
        assert rebuilt == events
        assert refreshed["review_expires"] == report["review_expires"] is None
        updated = json.loads(db.execute("SELECT plan FROM plans WHERE name='Codici'").fetchone()[0])
        assert updated["version"] == sync.PLAN_VERSION > 3


def test_confirm_latest_and_overlap_reconcile_truncated_repeated_heading_and_prefer_v(tmp_path):
    """M with truncated repeated 'Art. N.' reconciles with direct/V 'Art. N-bis.' across collections."""
    archives(tmp_path)
    files = inputs(tmp_path)
    attachment_truncated = (
        '</body><attachments><attachment><doc name="Codice Civile-art. 1159 bis">'
        "<mainBody><paragraph><content><p> Art. 1159. \n \n Usucapione speciale.</p>"
        "</content></paragraph></mainBody></doc></attachment></attachments>"
    ).encode()
    attachment_restored = attachment_truncated.replace(b"Art. 1159.", b"Art. 1159-bis.")

    # Codici-M has the 2020-02-01 update with the truncated repeated heading; Codici-V is stale.
    with ZipFile(files["Codici"]["M"]) as archive:
        m_latest_name = next(n for n in archive.namelist() if "090A0002_VIGENZA_2020-02" in n)
        m_latest_xml = archive.read(m_latest_name).replace(b"</body>", attachment_truncated)
    v_refreshed_xml = m_latest_xml.replace(attachment_truncated, attachment_restored)

    rewrite(
        files["Codici"]["M"],
        lambda n, xml: m_latest_xml if n == m_latest_name else xml,
    )
    rewrite(
        files["Codici"]["V"],
        lambda n, xml: xml.replace(b"Ultimo testo", b"Testo precedente") if "090A0002" in n else xml,
    )

    # Second collection ("Regi decreti") shares M but has refreshed V matching the direct export.
    rd_key = sync._key("Regi decreti")
    rd_files = {}
    for kind in "MOV":
        dst = tmp_path / f"sources/{rd_key}-{kind}.zip"
        dst.write_bytes(files["Codici"][kind].read_bytes())
        rd_files[kind] = dst
    rewrite(
        rd_files["V"],
        lambda n, xml: v_refreshed_xml if "090A0002" in n else xml,
    )
    files["Regi decreti"] = rd_files

    # Direct export matches the refreshed V rendition (with Art. 1159-bis.) for both collections.
    for direct_dir in (tmp_path / "sources", tmp_path / "sources" / rd_key):
        direct_dir.mkdir(parents=True, exist_ok=True)
        for day in ("2020-02-01", str(CUTOFF)):
            (direct_dir / f"090A0002-{day}.xml").write_bytes(v_refreshed_xml)

    result = sync.sync_history(tmp_path, CUTOFF, archives=files)
    cod_res = result["collections"]["Codici"]["acts"]["090A0002"]["resolution"]
    rd_res = result["collections"]["Regi decreti"]["acts"]["090A0002"]["resolution"]
    assert cod_res["selected"] == "M"
    assert cod_res["difference"] == "wording rendition"
    assert rd_res["selected"] == "V"
    assert result["overlap_reconciliations"]["090A0002"]["2020-02-01"] == [
        {"collections": ["Codici", "Regi decreti"], "class": "resa", "selected": "Regi decreti"}
    ]
    committed = git(tmp_path, "show", "HEAD:atti/090A0002.md")
    assert "Art. 1159-bis." in committed
    assert "Art. 1159." not in committed


def test_overlap_mv_substantive_difference_still_fails_closed(tmp_path):
    """An (M, V) overlap with a substantive wording difference must still fail closed."""
    archives(tmp_path)
    files = inputs(tmp_path)
    with ZipFile(files["Codici"]["M"]) as archive:
        m_latest_name = next(n for n in archive.namelist() if "090A0002_VIGENZA_2020-02" in n)
        m_latest_xml = archive.read(m_latest_name).replace(b"Ultimo testo", b"Testo febbraio")
    v_divergent_xml = m_latest_xml.replace(b"Testo febbraio", b"Testo sostanzialmente diverso")

    # Make 2020-02-01 distinct from 2020-01-01 so both collections emit an event on 2020-02-01.
    rewrite(files["Codici"]["M"], lambda n, xml: m_latest_xml if n == m_latest_name else xml)
    rewrite(files["Codici"]["V"], lambda n, xml: m_latest_xml if "090A0002" in n else xml)

    rd_key = sync._key("Regi decreti")
    rd_files = {}
    for kind in "MOV":
        dst = tmp_path / f"sources/{rd_key}-{kind}.zip"
        dst.write_bytes(files["Codici"][kind].read_bytes())
        rd_files[kind] = dst
    rewrite(
        rd_files["V"],
        lambda n, xml: v_divergent_xml if "090A0002" in n else xml,
    )
    files["Regi decreti"] = rd_files

    # Regi decreti's direct export confirms its divergent V; Codici already matches its own V (=M).
    rd_direct_dir = tmp_path / "sources" / rd_key
    rd_direct_dir.mkdir(parents=True, exist_ok=True)
    for day in ("2020-02-01", str(CUTOFF)):
        (rd_direct_dir / f"090A0002-{day}.xml").write_bytes(v_divergent_xml)

    with pytest.raises(QualityGateError, match="Conflicting collections"):
        sync.sync_history(tmp_path, CUTOFF, archives=files)


def test_retired_overlap_exception_in_prior_report_does_not_block_systemic_resa(
    tmp_path, monkeypatch
):
    """A prior eccezione_revisionata on a DIRECT_OVERLAPS act must not hijack systemic resa."""
    archives(tmp_path)
    files = inputs(tmp_path)
    attachment_truncated = (
        '</body><attachments><attachment><doc name="Codice Civile-art. 1159 bis">'
        "<mainBody><paragraph><content><p> Art. 1159. \n \n Usucapione speciale.</p>"
        "</content></paragraph></mainBody></doc></attachment></attachments>"
    ).encode()
    attachment_restored = attachment_truncated.replace(b"Art. 1159.", b"Art. 1159-bis.")

    with ZipFile(files["Codici"]["M"]) as archive:
        m_latest_name = next(n for n in archive.namelist() if "090A0002_VIGENZA_2020-02" in n)
        m_latest_xml = archive.read(m_latest_name).replace(b"</body>", attachment_truncated)
    v_refreshed_xml = m_latest_xml.replace(attachment_truncated, attachment_restored)

    rewrite(files["Codici"]["M"], lambda n, xml: m_latest_xml if n == m_latest_name else xml)
    rewrite(
        files["Codici"]["V"],
        lambda n, xml: xml.replace(b"Ultimo testo", b"Testo precedente") if "090A0002" in n else xml,
    )

    rd_key = sync._key("Regi decreti")
    rd_files = {}
    for kind in "MOV":
        dst = tmp_path / f"sources/{rd_key}-{kind}.zip"
        dst.write_bytes(files["Codici"][kind].read_bytes())
        rd_files[kind] = dst
    # Diverge 2020-01-01 in Regi decreti M so 090A0002 also has a genuine DIRECT_OVERLAPS day.
    rewrite(
        rd_files["M"],
        lambda n, xml: xml.replace(b"Ultimo testo", b"Testo divergente")
        if "090A0002_VIGENZA_2020-01" in n
        else xml,
    )
    rewrite(rd_files["V"], lambda n, xml: v_refreshed_xml if "090A0002" in n else xml)
    files["Regi decreti"] = rd_files

    for direct_dir in (tmp_path / "sources", tmp_path / "sources" / rd_key):
        direct_dir.mkdir(parents=True, exist_ok=True)
        for day in ("2020-02-01", str(CUTOFF)):
            (direct_dir / f"090A0002-{day}.xml").write_bytes(v_refreshed_xml)

    with sqlite3.connect(tmp_path / "history.sqlite") as db:
        sync._index(db, files, {}, 1)
        row_cod_jan = db.execute(
            "SELECT urn,code,publication,archive,source_sha256,body_sha256,member FROM versions"
            " WHERE archive='Codici-M' AND code='090A0002' AND day='2020-01-01'"
        ).fetchone()
        row_rd_jan = db.execute(
            "SELECT urn,code,publication,archive,source_sha256,body_sha256,member FROM versions"
            " WHERE archive=? AND code='090A0002' AND day='2020-01-01'",
            (f"{rd_key}-M",),
        ).fetchone()
        row_cod_feb = db.execute(
            "SELECT source_sha256 FROM versions"
            " WHERE archive='Codici-M' AND code='090A0002' AND day='2020-02-01'"
        ).fetchone()
        row_rd_feb = db.execute(
            "SELECT source_sha256 FROM versions"
            " WHERE archive=? AND code='090A0002'",
            (f"{rd_key}-V",),
        ).fetchone()

        jan_pin = overlap_digest((row_cod_jan[:3], "2020-01-01", row_cod_jan[3:6], row_rd_jan[3:6]))
        monkeypatch.setitem(
            sync.DIRECT_OVERLAPS,
            "090A0002",
            {sync._arbitration_digest([(jan_pin, row_cod_jan[4])])},
        )
        previous = {
            "090A0002": {
                "2020-01-01": [
                    {
                        "class": "export_akn",
                        "collections": ["Codici", "Regi decreti"],
                        "selected": "Codici",
                        "sources": {"Codici": row_cod_jan[4], "Regi decreti": row_rd_jan[4]},
                        "evidence_sha256": row_cod_jan[4],
                    }
                ],
                "2020-02-01": [
                    {
                        "class": "eccezione_revisionata",
                        "collections": ["Codici", "Regi decreti"],
                        "selected": "Regi decreti",
                        "sources": {"Codici": row_cod_feb[0], "Regi decreti": row_rd_feb[0]},
                        "reason": "Retired one-off pin superseded by systemic resa",
                    }
                ],
            }
        }
        _, report = sync._plan(db, files, CUTOFF, tmp_path / "sources", False, {}, {}, previous)
        assert report["overlap_reconciliations"]["090A0002"]["2020-01-01"][0]["class"] == "export_akn"
        assert report["overlap_reconciliations"]["090A0002"]["2020-02-01"] == [
            {"collections": ["Codici", "Regi decreti"], "class": "resa", "selected": "Regi decreti"}
        ]


def test_retired_overlap_exception_without_systemic_rule_still_fails_closed(tmp_path, monkeypatch):
    """A stale eccezione_revisionata in prior report.json must not be reused as export_akn."""
    archives(tmp_path)
    files = inputs(tmp_path)
    other = tmp_path / f"{sync._key('Leggi')}-M.zip"
    other.write_bytes(files["Codici"]["M"].read_bytes())
    rewrite(
        other,
        lambda n, xml: xml.replace(b"Ultimo testo", b"Testo divergente")
        if "090A0002" in n
        else xml,
    )
    files["Leggi"] = {"M": other}
    day = "2020-01-01"
    with sqlite3.connect(tmp_path / "history.sqlite") as db:
        sync._index(db, files, {}, 1)
        a, b = [
            db.execute(
                "SELECT urn,code,publication,archive,source_sha256,body_sha256 FROM versions"
                " WHERE archive=? AND code='090A0002' AND day=?",
                (archive, day),
            ).fetchone()
            for archive in ("Codici-M", other.stem)
        ]
        pin = overlap_digest((a[:3], day, a[3:6], b[3:6]))
        monkeypatch.setitem(
            sync.DIRECT_OVERLAPS,
            "090A0002",
            {sync._arbitration_digest([(pin, a[4])])},
        )
        previous = {
            "090A0002": {
                day: [
                    {
                        "class": "eccezione_revisionata",
                        "collections": ["Codici", "Leggi"],
                        "selected": "Codici",
                        "sources": {"Codici": a[4], "Leggi": b[4]},
                    }
                ]
            }
        }
        with pytest.raises(QualityGateError):
            sync._plan(db, files, CUTOFF, tmp_path / "sources", False, {}, {}, previous)

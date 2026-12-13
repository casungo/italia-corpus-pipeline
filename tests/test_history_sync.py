from datetime import date
import json
import subprocess
from zipfile import ZipFile

import pytest

from italia_corpus import history_sync as sync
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
    import zlib
    from pathlib import Path

    from italia_corpus.history import _render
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
    assert "Tariffa in formato grafico" in zlib.decompress(row[10]).decode("utf-8")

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

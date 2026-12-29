from datetime import date
from pathlib import Path
import sqlite3
import subprocess
from zipfile import ZipFile

import pytest

from italia_corpus import cli
from italia_corpus.history import build_history
from italia_corpus.snapshot import QualityGateError

CUTOFF = date(2026, 1, 1)


def archives(root: Path) -> None:
    sources = root / "sources"
    sources.mkdir()
    template = (Path(__file__).parent / "fixtures/first_version.akn").read_text()
    with (
        ZipFile(sources / "Codici-O.zip", "w") as original,
        ZipFile(sources / "Codici-M.zip", "w") as history,
        ZipFile(sources / "Codici-V.zip", "w") as current,
    ):
        for code, year in [("060A0001", "1960"), ("090A0002", "1990")]:
            prefix = f"{year}-08-18_{code}_"
            xml = template.replace("090G0294", code).replace("1990", year)
            for archive in (history, original):
                archive.writestr(prefix + "ORIGINALE_V0.xml", xml)
            if year == "1960":
                for i, day in enumerate(("1965-01-01", "1969-12-31", "1970-01-02"), 1):
                    history.writestr(
                        prefix + f"VIGENZA_{day}_V{i}.xml",
                        xml.replace("Testo iniziale", f"Testo {i}"),
                    )
            final = xml.replace("Testo iniziale", "Ultimo testo")
            history.writestr(prefix + "VIGENZA_2020-01-01_V4.xml", final)
            history.writestr(prefix + "VIGENZA_2020-02-01_V5.xml", final)
            history.writestr(prefix + "VIGENZA_2027-01-01_V6.xml", xml)
            current.writestr(prefix + "VIGENZA_2025-01-01_V0.xml", final)


def test_build_history(tmp_path: Path) -> None:
    archives(tmp_path)
    assert (
        cli.main(["normattiva", "history", str(tmp_path), "--until", str(CUTOFF), "--workers", "1"])
        == 0
    )
    repo = tmp_path / "codici"

    def git(*args):
        return subprocess.check_output(["git", *args], cwd=repo, text=True).strip()

    assert git("log", "--reverse", "--format=%as %cs").splitlines() == [
        f"{day} {day}" for day in ("1970-01-01", "1970-01-02", "1990-08-18", "2020-01-01")
    ]
    assert git("ls-tree", "-r", "--name-only", "HEAD~3") == "atti/060A0001.md"
    assert "Testo 2" in git("show", "HEAD~3:atti/060A0001.md")
    assert "Testo 3" in git("show", "HEAD~2:atti/060A0001.md")
    assert "versione_data: 1970-01-02" in git("show", "HEAD~2:atti/060A0001.md")
    assert git("diff", "--name-only", "HEAD~1", "HEAD").splitlines() == [
        "atti/060A0001.md",
        "atti/090A0002.md",
    ]
    assert git("remote") == git("status", "--porcelain") == ""
    with pytest.raises(FileExistsError):
        build_history(tmp_path, CUTOFF, 1)


def test_resume_and_reject_archive_changes(tmp_path: Path) -> None:
    archives(tmp_path)
    first = build_history(tmp_path, CUTOFF, 1)
    assert first["future_versions"] == first["unchanged_versions"] == 2
    assert all(r["current_match"] and r["original_match"] for r in first["acts"].values())
    (tmp_path / "codici").rename(tmp_path / "previous")
    assert first == build_history(tmp_path, CUTOFF, 1)
    (tmp_path / "codici").rename(tmp_path / "second")
    with ZipFile(tmp_path / "sources/Codici-M.zip", "a") as archive:
        archive.writestr("extra.xml", "invalid")
    with pytest.raises(QualityGateError, match="Changed archive"):
        build_history(tmp_path, CUTOFF, 1)
    assert not (tmp_path / "codici").exists()


def test_reject_corrupt_render(tmp_path: Path) -> None:
    archives(tmp_path)
    build_history(tmp_path, CUTOFF, 1)
    (tmp_path / "codici").rename(tmp_path / "previous")
    with sqlite3.connect(tmp_path / "history.sqlite") as db:
        db.execute("UPDATE versions SET markdown_sha256='wrong' WHERE day='1970-01-02'")
    with pytest.raises(QualityGateError, match="Invalid cached Markdown"):
        build_history(tmp_path, CUTOFF, 1)
    assert not (tmp_path / "codici").exists()


def test_past_cutoff_excludes_unpublished_acts(tmp_path: Path) -> None:
    archives(tmp_path)
    report = build_history(tmp_path, date(1970, 1, 1), 1)
    assert report["commits"] == 1
    assert list(report["acts"]) == ["060A0001"]
    assert report["acts"]["060A0001"]["current_match"] is None


@pytest.mark.parametrize(
    "answer,selected", [("Ultimo testo", "V"), ("Differente", "M"), ("Terzo", "M")]
)
def test_direct_export_resolves_only_matching_text(
    tmp_path: Path, answer: str, selected: str
) -> None:
    archives(tmp_path)
    path = tmp_path / "sources/Codici-M.zip"
    with ZipFile(path) as old:
        rows = [(name, old.read(name)) for name in old.namelist()]
    with ZipFile(path, "w") as new:
        for name, xml in rows:
            if "090A0002_VIGENZA_2020-02-01" in name:
                direct = xml.replace(b"Ultimo testo", answer.encode())
                for day in ("2020-02-01", str(CUTOFF)):
                    (tmp_path / f"sources/090A0002-{day}.xml").write_bytes(direct)
                xml = xml.replace(b"Ultimo testo", b"Differente")
            new.writestr(name, xml)
    result = build_history(tmp_path, CUTOFF, 1)
    assert result["acts"]["090A0002"]["resolution"]["selected"] == selected
    assert result["unresolved"] == (["090A0002"] if answer == "Terzo" else [])
    expected = "Ultimo testo" if selected == "V" else "Differente"
    assert expected in (tmp_path / "codici/atti/090A0002.md").read_text()


def test_module_history_uses_the_local_command(monkeypatch, tmp_path: Path) -> None:
    from italia_corpus import __main__

    def forbid_publish(*args, **kwargs):
        pytest.fail("history must not publish a snapshot")

    monkeypatch.setattr(__main__, "publish_normattiva_snapshot", forbid_publish)
    archives(tmp_path)
    with pytest.raises(SystemExit) as result:
        __main__.main(
            ["normattiva", "history", str(tmp_path), "--until", str(CUTOFF), "--workers", "1"]
        )
    assert result.value.code == 0
    assert (tmp_path / "codici/.git").is_dir()


def test_navigation_equivalence_preserves_every_word() -> None:
    from italia_corpus.history_review import navigation_headings

    archive = " (( (Titolo).))\n                                    ((Paragrafo.))"
    direct = " (( (Titolo).)). \n \n ((Paragrafo.))"
    assert navigation_headings(archive) == navigation_headings(direct)
    for changed in [direct.replace("Titolo", "Altro"), direct.replace("Paragrafo.", "Paragrafo")]:
        assert navigation_headings(archive) != navigation_headings(changed)


def test_reviewed_versions_do_not_backdate_judgment(tmp_path: Path) -> None:
    import hashlib
    import zlib
    from italia_corpus.history_review import before_note_404, review_penal

    def digest(value):
        return hashlib.sha256(value.encode()).hexdigest()

    baseline = '<a id="art-586" data-akn-name="article"></a>\nfatto prevenuto come'
    corrected = baseline.replace("prevenuto", "preveduto")
    note = (
        "\n------------\n\nAGGIORNAMENTO (404)\n\nSuccessivamente la Corte Costituzionale "
        "con sentenza n. 196 (in G.U. 1ª s.s. 18/11/2026, n. 46) ha dichiarato...\n"
    )

    def annotated(text):
        return corrected + "\n" + text + "\n (404) (355)\n" + note

    september = before_note_404(annotated("A"))
    current = before_note_404(annotated("C"))
    assert "(404)" not in current and "(355)" in current
    with pytest.raises(QualityGateError):
        before_note_404(annotated("C").replace("18/11", "19/11"))
    replies = {
        "1970-01-01": corrected,
        "2026-10-22": annotated("A"),
        "2026-10-23": annotated("B"),
        "2026-10-30": annotated("B"),
        "2026-10-31": annotated("C"),
        "2026-11-17": annotated("C"),
        "2026-11-18": annotated("C"),
        "2026-12-12": annotated("C"),
    }

    def direct(day):
        return replies[day], digest(replies[day])

    with sqlite3.connect(tmp_path / "events.sqlite") as db:
        db.execute(
            "CREATE TABLE versions (archive,member,code,urn,day,event,articles,source_sha256,body_sha256,markdown_sha256,markdown)"
        )
        active = []
        for day in ("1969-12-11", "2026-09-30", "2026-10-23", "2026-10-31"):
            body = baseline if day.startswith("1969") else september
            md = "---\nurn: test\n---\n" + body + "\n"
            row = db.execute(
                "INSERT INTO versions VALUES ('Codici-M',?,'030U1398','test',?,'versione',1,'hash',?,?,?)",
                (day + ".xml", day, digest(body), digest(md), zlib.compress(md.encode())),
            )
            active.append((day, "030U1398", "versione", digest(body), row.lastrowid, digest(md)))
        replies["2026-10-30"] = annotated("unexpected")
        with pytest.raises(QualityGateError):
            review_penal(db, active, direct, digest(current), "2026-12-12")
        replies["2026-10-30"] = annotated("B")
        evidence = review_penal(db, active, direct, digest(current), "2026-12-12")
        assert evidence["article_586_versions"] == 1
        assert active[0][3] == digest(corrected)
        assert active[-3][3] == digest(before_note_404(annotated("B")))
        assert active[-2][3] == digest(current)
        assert active[-1][:4] == (
            "2026-11-18",
            "030U1398",
            "nota editoriale",
            digest(annotated("C")),
        )
        assert "note_405_publication" not in evidence


def test_penal_note_405_event_is_dated_to_the_consolidation(tmp_path: Path) -> None:
    """A later consolidation is accepted only as the editorial note 405 append.

    The as-of export of any day after 10 December 2026 carries both editorial
    notes; stripping note 405 must reproduce the text verified on 18 November,
    and the new event keeps the consolidation day, not the query day.
    """
    import hashlib
    import zlib
    from italia_corpus.history_review import before_note_404, before_note_405, review_penal

    def digest(value):
        return hashlib.sha256(value.encode()).hexdigest()

    baseline = '<a id="art-586" data-akn-name="article"></a>\nfatto prevenuto come'
    corrected = baseline.replace("prevenuto", "preveduto")
    note_404 = (
        "\n------------\n\nAGGIORNAMENTO (404)\n\nSuccessivamente la Corte Costituzionale "
        "con sentenza n. 196 (in G.U. 1ª s.s. 18/11/2026, n. 46) ha dichiarato...\n"
    )
    note_405 = (
        "\n------------\n\nAGGIORNAMENTO (405)\n\nLa Corte Costituzionale, "
        "con sentenza 19 ottobre - 3 dicembre 2026, n. 209 (in G.U. 1ª s.s. 9/12/2026, n. 49), "
        "ha dichiarato...\n"
    )

    def annotated(text):
        return corrected + "\n" + text + "\n ((374))\n \n (404) (355)\n" + note_404

    def annotated_405(text):
        return corrected + "\n" + text + "\n (374) ((405))\n \n (404) (355)\n" + note_404 + note_405

    assert before_note_405(annotated_405("C")) == annotated("C")
    september = before_note_404(annotated("A"))
    current = before_note_404(annotated("C"))
    replies = {
        "1970-01-01": corrected,
        "2026-10-22": annotated("A"),
        "2026-10-23": annotated("B"),
        "2026-10-30": annotated("B"),
        "2026-10-31": annotated("C"),
        "2026-11-17": annotated("C"),
        "2026-11-18": annotated("C"),
        "2026-12-10": annotated_405("C"),
        "2026-12-22": annotated_405("C"),
        "2026-12-23": annotated_405("C"),
    }

    def direct(day):
        return replies[day], digest(replies[day])

    with sqlite3.connect(tmp_path / "events.sqlite") as db:
        db.execute(
            "CREATE TABLE versions (archive,member,code,urn,day,event,articles,source_sha256,"
            "body_sha256,markdown_sha256,markdown,PRIMARY KEY (archive,member))"
        )
        active = []
        for day in ("1969-12-11", "2026-09-30", "2026-10-23", "2026-10-31"):
            body = baseline if day.startswith("1969") else september
            md = "---\nurn: test\n---\n" + body + "\n"
            row = db.execute(
                "INSERT INTO versions VALUES ('Codici-M',?,'030U1398','test',?,'versione',1,'hash',?,?,?)",
                (day + ".xml", day, digest(body), digest(md), zlib.compress(md.encode())),
            )
            active.append((day, "030U1398", "versione", digest(body), row.lastrowid, digest(md)))
        evidence = review_penal(db, active, direct, digest(current), "2026-12-22")
        assert evidence["note_405_publication"] == "2026-12-10"
        assert active[-1][:4] == (
            "2026-12-10",
            "030U1398",
            "nota editoriale",
            digest(annotated_405("C")),
        )
        assert active[-2][:4] == ("2026-11-18", "030U1398", "nota editoriale", digest(annotated("C")))
        row_405 = active[-1][4]
        # A later cycle rebuilds the plan from the archive rows and replays the
        # same canonical reviewed rows with stable row ids.
        fresh = []
        for day in ("1969-12-11", "2026-09-30", "2026-10-23", "2026-10-31"):
            rowid, body_sha, md_sha = db.execute(
                "SELECT rowid,body_sha256,markdown_sha256 FROM versions "
                "WHERE archive='Codici-M' AND member=?",
                (day + ".xml",),
            ).fetchone()
            fresh.append((day, "030U1398", "versione", body_sha, rowid, md_sha))
        review_penal(db, fresh, direct, digest(current), "2026-12-23")
        assert fresh[-1][4] == row_405
        db.commit()
        stored = db.execute(
            "SELECT COUNT(*) FROM versions WHERE archive='direct'"
        ).fetchone()[0]
        assert stored == 4
        # Any other drift between the as-of export and the audited consolidation fails.
        replies["2026-12-23"] = annotated_405("D")
        with pytest.raises(QualityGateError):
            review_penal(db, active, direct, digest(current), "2026-12-23")
        replies["2026-12-10"] = annotated("C")
        with pytest.raises(QualityGateError):
            review_penal(db, active, direct, digest(current), "2026-12-23")


def test_reviewed_penal_rows_are_shared_across_collections(tmp_path: Path) -> None:
    """The same audited member replays stably in every collection that carries it.

    Regi decreti holds the exact Penal Code members already reviewed for Codici.
    The second replay must adopt the written rows unchanged (stable row ids and
    digests), so plans of both collections compare equal with zero conflict.
    """
    import hashlib
    import zlib
    from italia_corpus.history_review import PENAL_MEMBER_SHA256, before_note_404, review_penal

    def digest(value):
        return hashlib.sha256(value.encode()).hexdigest()

    baseline = '<a id="art-586" data-akn-name="article"></a>\nfatto prevenuto come'
    corrected = baseline.replace("prevenuto", "preveduto")
    note = (
        "\n------------\n\nAGGIORNAMENTO (404)\n\nSuccessivamente la Corte Costituzionale "
        "con sentenza n. 196 (in G.U. 1ª s.s. 18/11/2026, n. 46) ha dichiarato...\n"
    )

    def annotated(text):
        return corrected + "\n" + text + "\n (404) (355)\n" + note

    september = before_note_404(annotated("A"))
    current = before_note_404(annotated("C"))
    replies = {
        "1970-01-01": corrected,
        "2026-10-22": annotated("A"),
        "2026-10-23": annotated("B"),
        "2026-10-30": annotated("B"),
        "2026-10-31": annotated("C"),
        "2026-11-17": annotated("C"),
        "2026-11-18": annotated("C"),
        "2026-12-12": annotated("C"),
    }

    def direct(day):
        return replies[day], digest(replies[day])

    collections = ("Codici", "Other")
    with sqlite3.connect(tmp_path / "events.sqlite") as db:
        db.execute(
            "CREATE TABLE versions (archive,member,code,urn,day,event,articles,"
            "source_sha256,body_sha256,markdown_sha256,markdown,"
            "publication TEXT NOT NULL DEFAULT '',"
            "PRIMARY KEY (archive,member),"
            "UNIQUE (archive,urn,code,publication,day,event))"
        )
        first = None
        for collection in collections:
            active = []
            for day in ("1969-12-11", "2026-09-30", "2026-10-23", "2026-10-31"):
                body = baseline if day.startswith("1969") else september
                md = "---\nurn: test\n---\n" + body + "\n"
                member = "REGIO DECRETO_test/day" + day + ".xml"
                row = db.execute(
                    "INSERT INTO versions(archive,member,code,urn,day,event,articles,"
                    "source_sha256,body_sha256,markdown_sha256,markdown) "
                    "VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                    (
                        f"{collection}-M",
                        member,
                        "030U1398",
                        "test",
                        day,
                        "versione",
                        1,
                        PENAL_MEMBER_SHA256,
                        digest(body),
                        digest(md),
                        zlib.compress(md.encode()),
                    ),
                )
                active.append((day, "030U1398", "versione", digest(body), row.lastrowid, digest(md)))
            review_penal(db, active, direct, digest(current), "2026-12-12")
            db.commit()
            if collection == "Codici":
                first = list(active)

        # The second replay adopts the canonical reviewed rows: every event the
        # review rewrote (the corrected baseline and the dated direct exports)
        # keeps the exact row id and digests of the first collection's plan.
        assert first is not None and len(first) == len(active)
        for before, after in zip(first, active):
            if after[0] == "2026-09-30":
                # Versions outside the audited window keep each collection's
                # own archive row: the bodies coincide, so they merge as equal.
                assert after[3] == before[3]
                continue
            assert after[4] == before[4], (before, after)
            assert after[3] == before[3]
            assert after[5] == before[5]
        # Reviewed rows exist exactly once each, with stable publication defaults.
        rows = db.execute(
            "SELECT archive,member,publication FROM versions "
            "WHERE archive IN ('Codici-M+586','direct') ORDER BY rowid"
        ).fetchall()
        assert len(rows) == 4
        assert all(publication == "" for _, _, publication in rows)


def test_penal_review_refreshed_archive_with_2026_12_10_consolidation(tmp_path: Path) -> None:
    """Refreshed archives carrying 2026-10-31 (note 404) and 2026-12-10 (note 405)
    still restore Art. 586, 2026-10-23, 2026-10-31, and both editorial notes,
    and preserve any subsequent version after 2026-12-10."""
    import hashlib
    import zlib
    from italia_corpus.history import _has_audited_penal_window
    from italia_corpus.history_review import (
        PENAL_MEMBER_SHA256,
        before_note_404,
        before_note_405,
        review_penal,
    )

    def digest(value: str) -> str:
        return hashlib.sha256(value.encode()).hexdigest()

    baseline = '<a id="art-586" data-akn-name="article"></a>\nfatto prevenuto come'
    corrected = baseline.replace("prevenuto", "preveduto")
    note_404 = (
        "\n------------\n\nAGGIORNAMENTO (404)\n\nSuccessivamente la Corte Costituzionale "
        "con sentenza n. 196 (in G.U. 1ª s.s. 18/11/2026, n. 46) ha dichiarato...\n"
    )
    note_405 = (
        "\n------------\n\nAGGIORNAMENTO (405)\n\nLa Corte Costituzionale, "
        "con sentenza 19 ottobre - 3 dicembre 2026, n. 209 (in G.U. 1ª s.s. 9/12/2026, n. 49), "
        "ha dichiarato...\n"
    )

    def annotated(text: str) -> str:
        return corrected + "\n" + text + "\n ((374))\n \n (404) (355)\n" + note_404

    def annotated_405(text: str) -> str:
        return (
            corrected
            + "\n"
            + text
            + "\n (374) ((405))\n \n (404) (355)\n"
            + note_404
            + note_405
        )

    september = before_note_404(annotated("A"))
    last_clean = before_note_404(annotated("C"))
    nov_18 = annotated("C")
    dec_10 = annotated_405("C")
    assert before_note_405(dec_10) == nov_18
    future_body = annotated_405("D")
    replies = {
        "1970-01-01": corrected,
        "2026-10-22": annotated("A"),
        "2026-10-23": annotated("B"),
        "2026-10-30": annotated("B"),
        "2026-10-31": annotated("C"),
        "2026-11-17": annotated("C"),
        "2026-11-18": nov_18,
        "2026-12-10": dec_10,
        "2026-12-23": dec_10,
    }

    def direct(day: str) -> tuple[str, str]:
        return replies[day], digest(replies[day])

    with sqlite3.connect(tmp_path / "events.sqlite") as db:
        db.execute(
            "CREATE TABLE versions (archive,member,code,urn,day,event,articles,source_sha256,"
            "body_sha256,markdown_sha256,markdown,PRIMARY KEY (archive,member))"
        )

        def build_active(archive: str, extra_future: bool = False) -> list[tuple]:
            entries = [
                ("1969-12-11", baseline, "hash-base"),
                ("2026-09-30", september, PENAL_MEMBER_SHA256),
                ("2026-10-23", september, PENAL_MEMBER_SHA256),
                ("2026-10-31", nov_18, "hash-402"),
                ("2026-12-10", dec_10, "hash-403"),
            ]
            if extra_future:
                entries.append(("2027-01-15", future_body, "hash-404"))
            result = []
            for day, body, sha in entries:
                md = "---\nurn: test\n---\n" + body + "\n"
                row = db.execute(
                    "INSERT INTO versions VALUES (?,?, '030U1398','test',?,'versione',1,?,?,?,?)",
                    (archive, day + ".xml", day, sha, digest(body), digest(md), zlib.compress(md.encode())),
                )
                result.append((day, "030U1398", "versione", digest(body), row.lastrowid, digest(md)))
            return result

        # Codici-style: stale V (before_note_404) against refreshed M.
        codici_active = build_active("Codici-M")
        assert _has_audited_penal_window(db, codici_active)
        evidence = review_penal(db, codici_active, direct, digest(last_clean), "2026-12-23")
        assert evidence["note_405_publication"] == "2026-12-10"
        assert [(v[0], v[2], v[3]) for v in codici_active] == [
            ("1969-12-11", "versione", digest(corrected)),
            ("2026-09-30", "versione", digest(september)),
            ("2026-10-23", "versione", digest(before_note_404(annotated("B")))),
            ("2026-10-31", "versione", digest(last_clean)),
            ("2026-11-18", "nota editoriale", digest(nov_18)),
            ("2026-12-10", "nota editoriale", digest(dec_10)),
        ]

        # Regi decreti-style: refreshed V (matching dec_10) against refreshed M.
        regi_active = build_active("Regi-M")
        assert _has_audited_penal_window(db, regi_active)
        review_penal(db, regi_active, direct, digest(dec_10), "2026-12-23")
        assert [v[4] for v in regi_active if v[0] != "2026-09-30"] == [
            v[4] for v in codici_active if v[0] != "2026-09-30"
        ]

        # Unknown current_digest fails closed.
        bad_active = build_active("Bad-M")
        with pytest.raises(QualityGateError):
            review_penal(db, bad_active, direct, digest("unexpected"), "2026-12-23")

        # Future version after 2026-12-10 stays untouched at active[-1].
        future_active = build_active("Future-M", extra_future=True)
        assert _has_audited_penal_window(db, future_active)
        review_penal(db, future_active, direct, digest(future_body), "2027-01-15")
        assert future_active[-1][:4] == ("2027-01-15", "030U1398", "versione", digest(future_body))
        assert future_active[-2][:4] == ("2026-12-10", "030U1398", "nota editoriale", digest(dec_10))
        assert future_active[0][3] == digest(corrected)


def test_penal_review_accepts_art_609_nonies_heading_fix(tmp_path: Path) -> None:
    """Direct exports updated on 2026-12-29 fix Art. 609 novies -> nonies while
    pre-refresh archive ZIPs still carry novies; accept only that exact heading fix."""
    import hashlib
    import zlib
    from italia_corpus.history_review import (
        PENAL_MEMBER_SHA256,
        before_note_404,
        review_penal,
    )

    def digest(value: str) -> str:
        return hashlib.sha256(value.encode()).hexdigest()

    baseline = '<a id="art-586" data-akn-name="article"></a>\nfatto prevenuto come'
    corrected = baseline.replace("prevenuto", "preveduto")
    old_heading = '<a id="art-609-novies" data-akn-name="article"></a>\n## Art. 609 novies'
    new_heading = '<a id="art-609-nonies" data-akn-name="article"></a>\n## Art. 609 nonies'
    note_404 = (
        "\n------------\n\nAGGIORNAMENTO (404)\n\nSuccessivamente la Corte Costituzionale "
        "con sentenza n. 196 (in G.U. 1ª s.s. 18/11/2026, n. 46) ha dichiarato...\n"
    )
    note_405 = (
        "\n------------\n\nAGGIORNAMENTO (405)\n\nLa Corte Costituzionale, "
        "con sentenza 19 ottobre - 3 dicembre 2026, n. 209 (in G.U. 1ª s.s. 9/12/2026, n. 49), "
        "ha dichiarato...\n"
    )

    def annotated(text: str, heading: str) -> str:
        return (
            corrected
            + "\n"
            + heading
            + "\n"
            + text
            + "\n ((374))\n \n (404) (355)\n"
            + note_404
        )

    def annotated_405(text: str, heading: str) -> str:
        return (
            corrected
            + "\n"
            + heading
            + "\n"
            + text
            + "\n (374) ((405))\n \n (404) (355)\n"
            + note_404
            + note_405
        )

    september_archive = before_note_404(annotated("A", old_heading))
    nov_18_archive = annotated("C", old_heading)
    dec_10_archive = annotated_405("C", old_heading)

    replies = {
        "1970-01-01": corrected,
        "2026-10-22": annotated("A", new_heading),
        "2026-10-23": annotated("B", new_heading),
        "2026-10-30": annotated("B", new_heading),
        "2026-10-31": annotated("C", new_heading),
        "2026-11-17": annotated("C", new_heading),
        "2026-11-18": annotated("C", new_heading),
        "2026-12-10": annotated_405("C", new_heading),
        "2026-12-29": annotated_405("C", new_heading),
    }

    def direct(day: str) -> tuple[str, str]:
        return replies[day], digest(replies[day])

    with sqlite3.connect(tmp_path / "events.sqlite") as db:
        db.execute(
            "CREATE TABLE versions (archive,member,code,urn,day,event,articles,source_sha256,"
            "body_sha256,markdown_sha256,markdown,PRIMARY KEY (archive,member))"
        )

        def build_active(archive: str, heading_entries: list[tuple[str, str, str]]) -> list[tuple]:
            result = []
            for day, body, sha in heading_entries:
                md = "---\nurn: test\n---\n" + body + "\n"
                row = db.execute(
                    "INSERT INTO versions VALUES (?,?, '030U1398','test',?,'versione',1,?,?,?,?)",
                    (archive, day + ".xml", day, sha, digest(body), digest(md), zlib.compress(md.encode())),
                )
                result.append((day, "030U1398", "versione", digest(body), row.lastrowid, digest(md)))
            return result

        # Refreshed archive rows with novies match direct exports with nonies.
        refreshed = build_active(
            "Regi-M",
            [
                ("1969-12-11", baseline, "hash-base"),
                ("2026-09-30", september_archive, PENAL_MEMBER_SHA256),
                ("2026-10-23", september_archive, PENAL_MEMBER_SHA256),
                ("2026-10-31", nov_18_archive, "hash-402"),
                ("2026-12-10", dec_10_archive, "hash-403"),
            ],
        )
        evidence = review_penal(db, refreshed, direct, digest(dec_10_archive), "2026-12-29")
        assert evidence["note_405_publication"] == "2026-12-10"

        # Any unrelated difference still fails closed.
        tampered = build_active(
            "Tampered-M",
            [
                ("1969-12-11", baseline, "hash-base"),
                ("2026-09-30", september_archive + " extra", PENAL_MEMBER_SHA256),
                ("2026-10-23", september_archive + " extra", PENAL_MEMBER_SHA256),
                ("2026-10-31", nov_18_archive, "hash-402"),
                ("2026-12-10", dec_10_archive, "hash-403"),
            ],
        )
        with pytest.raises(QualityGateError, match="Conflicting dated exports for the Penal Code"):
            review_penal(db, tampered, direct, digest(dec_10_archive), "2026-12-29")


def test_history_db_markdown_blobs_deduplication_and_compact_legacy_migration(tmp_path: Path) -> None:
    import zlib
    from italia_corpus import history

    archives(tmp_path)
    build_history(tmp_path, CUTOFF, 1)
    db_path = tmp_path / "history.sqlite"

    # Fresh DB stores deduplicated zstd blobs in markdown_blobs with versions.markdown = NULL.
    with sqlite3.connect(db_path) as db:
        total_rows = db.execute("SELECT count(*) FROM versions").fetchone()[0]
        inline_rows = db.execute("SELECT count(*) FROM versions WHERE markdown IS NOT NULL").fetchone()[0]
        unique_blobs = db.execute("SELECT count(*) FROM markdown_blobs").fetchone()[0]
        assert total_rows > unique_blobs > 0
        assert inline_rows == 0
        # Simulate a legacy DB: move blobs back to inline zlib and clear markdown_blobs.
        samples: dict[int, bytes] = {}
        for (rowid, sha) in db.execute("SELECT rowid, markdown_sha256 FROM versions").fetchall():
            raw = history.read_version_markdown(db, rowid)
            samples[rowid] = raw
            db.execute("UPDATE versions SET markdown=? WHERE rowid=?", (zlib.compress(raw), rowid))
        db.execute("DELETE FROM markdown_blobs")
        db.commit()
        # Dual-read still works on inline zlib rows.
        for rowid, expected in samples.items():
            assert history.read_version_markdown(db, rowid) == expected

    result = history.compact_history_db(db_path)
    assert result["migrated_rows"] == len(samples)
    assert result["unique_blobs"] == unique_blobs
    with sqlite3.connect(db_path) as db:
        assert db.execute("SELECT count(*) FROM versions WHERE markdown IS NOT NULL").fetchone()[0] == 0
        for rowid, expected in samples.items():
            assert history.read_version_markdown(db, rowid) == expected

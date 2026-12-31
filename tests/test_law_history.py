from datetime import date
from pathlib import Path

import pytest

from italia_corpus import cli
from italia_corpus.akn import akn_xml_to_markdown
from italia_corpus.converter import Candidate, ConversionReport, discover_candidate
from italia_corpus.git_ops import git, stage_snapshot
from italia_corpus.law_history import act_revisions, snapshot_revisions
from italia_corpus.snapshot import QualityGateError

START = date(2026, 12, 9)
END = date(2026, 12, 12)


def version(day: str, text: str, publication: str = "2026-12-09") -> Candidate:
    xml = (Path(__file__).parent / "fixtures/complex.xml").read_text()
    xml = xml.replace(
        "</identification>",
        f"""
        <FRBRExpression><FRBRdate date="{day}"/></FRBRExpression></identification>
        <publication date="{publication}"/>""",
    ).replace("Vedi", text)
    candidate = discover_candidate("Leggi", "V", "law.xml", xml.encode(), ConversionReport())
    assert candidate
    return candidate


def render(candidate: Candidate) -> str:
    assert candidate.content
    return akn_xml_to_markdown(candidate.content, {}, candidate.repo_path)[1]


def test_replay_between_checks_and_tag_only_final_snapshot(tmp_path: Path) -> None:
    old = version("2026-12-09", "Iniziale")
    middle = version("2026-12-10", "Intermedio")
    current = version("2026-12-12", "Finale")
    path = current.repo_path
    repo = tmp_path / "repo"
    snapshot = tmp_path / "snapshot"
    for root, candidate in [(repo, old), (snapshot, current)]:
        (root / "atti").mkdir(parents=True)
        (root / path).write_text(render(candidate))
    cwd = str(repo)
    for args in [
        ["init"],
        ["config", "user.name", "Test"],
        ["config", "user.email", "test@example.com"],
        ["add", "."],
        ["commit", "-m", "baseline"],
    ]:
        git(args, cwd)
    (snapshot / "manifest.json").write_text("{}")
    calls = []

    def fetch(source: str, day: str) -> bytes:
        calls.append(day)
        assert middle.content
        return middle.content.encode()

    revisions = snapshot_revisions(
        [current],
        {},
        repo,
        snapshot,
        {"coverage_date": START.isoformat(), "files": {path: "old"}},
        {"coverage_date": END.isoformat(), "files": {path: "new"}},
        fetch,
    )
    assert calls == ["2026-12-11"]
    staged = stage_snapshot(snapshot, repo, [], revisions)
    assert staged
    tag, baseline = staged
    assert git(["rev-parse", "HEAD~3"], cwd).stdout.strip() == baseline
    assert git(["rev-parse", tag + "^{}"], cwd).stdout == git(["rev-parse", "HEAD"], cwd).stdout
    assert git(["show", "HEAD~2:" + path], cwd).stdout == render(middle)
    assert git(["show", "HEAD~1:" + path], cwd).stdout == render(current)
    assert git(["diff", "--name-only", "HEAD~1", "HEAD"], cwd).stdout == "manifest.json\n"
    assert git(["status", "--porcelain"], cwd).stdout == ""
    dates = git(["log", "--reverse", "--format=%as %cs", "--", path], cwd).stdout.splitlines()
    assert dates[1:] == ["2026-12-10 2026-12-10", "2026-12-12 2026-12-12"]


def test_publication_timestamp_and_missing_evidence() -> None:
    candidate = version("2026-12-10", "Testo", "2026-12-10T14:29:00Z")
    revisions = act_revisions(candidate, "", render(candidate), START, END, {}, pytest.fail)
    assert revisions[0].when.isoformat() == "2026-12-10T15:29:00+01:00"
    assert revisions[0].event == "pubblicazione" and not revisions[0].day_only
    unknown = version("", "Testo", "")
    assert not act_revisions(unknown, "", render(unknown), START, END, {}, pytest.fail)
    before = render(version("2026-12-09", "Testo"))
    assert not act_revisions(candidate, before, render(candidate), START, END, {}, pytest.fail)


@pytest.mark.parametrize("reply", [b"incomplete", b"future", b"wrong-urn"])
def test_invalid_intermediate_version_blocks_publication(reply: bytes) -> None:
    current = version("2026-12-12", "Nuovo")
    assert current.content
    if reply == b"future":
        reply = current.content.encode()
    elif reply == b"wrong-urn":
        reply = current.content.replace("urn:nir:", "urn:other:").encode()
    with pytest.raises(QualityGateError):
        act_revisions(
            current,
            render(version("2026-12-09", "Prima")),
            render(current),
            START,
            END,
            {},
            lambda *_: reply,
        )


def test_normattiva_cli_accepts_options_before_directory(monkeypatch, tmp_path: Path) -> None:
    from italia_corpus import __main__

    calls = []
    monkeypatch.setattr(
        __main__, "publish_normattiva_snapshot", lambda *args, **kw: calls.append((args, kw))
    )
    assert cli.main(["normattiva", "--dry-run", str(tmp_path)]) == 0
    assert calls[0][0] == (str(tmp_path), None)
    assert calls[0][1]["dry_run"] is True


def test_undated_bulk_text_requires_matching_direct_export() -> None:
    candidate = version("", "Nuovo")
    before = render(version("2026-12-09", "Iniziale"))
    for text, expected in [("Nuovo", ["2026-12-10"]), ("Altro", [])]:
        direct = version("2026-12-10", text)
        assert direct.content
        revisions = act_revisions(
            candidate, before, render(candidate), START, END, {}, lambda *_: direct.content.encode()
        )
        assert [r.stamp for r in revisions] == expected


def test_reverted_change_is_visible_and_late_delivery_keeps_version_date() -> None:
    first = version("2026-12-09", "Iniziale")
    second = version("2026-12-10", "Intermedio")
    third = version("2026-12-11", "Iniziale")
    assert second.content
    revisions = act_revisions(
        third, render(first), render(third), END, END, {}, lambda *_: second.content.encode()
    )
    assert [r.stamp for r in revisions] == ["2026-12-10", "2026-12-11"]


def test_same_day_originals_share_one_commit_and_keep_exact_time_separate(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    snapshot = tmp_path / "snapshot"
    repo.mkdir()
    cwd = str(repo)
    for args in [
        ["init"],
        ["config", "user.name", "Test"],
        ["config", "user.email", "test@example.com"],
        ["commit", "--allow-empty", "-m", "baseline"],
    ]:
        git(args, cwd)
    (snapshot / "originals").mkdir(parents=True)
    paths = []
    for code, stamp in enumerate(["2026-12-10", "2026-12-10", "2026-12-10T15:29:00+01:00"]):
        path = f"originals/{code}.md"
        paths.append(path)
        (snapshot / path).write_text(
            f"---\nurn: urn:gu:sg:2026-12-10;{code}\ndata_pubblicazione: {stamp}\n"
            "fonte: Gazzetta Ufficiale\nfonte_versione: originale\n---\nTesto\n"
        )
    (snapshot / "manifest.json").write_text("{}")
    revisions = snapshot_revisions(
        [],
        {},
        repo,
        snapshot,
        {"coverage_date": START.isoformat(), "files": {"old": "hash"}},
        {"coverage_date": END.isoformat(), "gazzetta": {"files": paths}},
        pytest.fail,
    )
    stage_snapshot(snapshot, repo, [], revisions)
    assert git(["log", "-2", "--format=%aI %cI", "--", "originals"], cwd).stdout.splitlines() == [
        "2026-12-10T15:29:00+01:00 2026-12-10T15:29:00+01:00",
        "2026-12-10T00:00:00+01:00 2026-12-10T00:00:00+01:00",
    ]
    assert git(["ls-tree", "-r", "--name-only", "HEAD~2"], cwd).stdout.splitlines() == paths[:2]


def test_first_consolidated_version_is_not_backdated_to_publication() -> None:
    raw = (Path(__file__).parent / "fixtures/first_version.akn").read_bytes()
    candidate = discover_candidate("Leggi", "V", "law.xml", raw, ConversionReport())
    assert candidate

    def fetch(source: str, day: str) -> bytes:
        assert day == "1990-09-02"
        return raw

    revisions = act_revisions(
        candidate, "", render(candidate), date(1990, 8, 17), date(1990, 9, 3), {}, fetch
    )
    assert [(r.event, r.stamp) for r in revisions] == [("versione", "1990-09-02")]


def test_dated_import_groups_changes_without_touching_head_or_index(tmp_path):
    from datetime import datetime

    from italia_corpus.git_ops import _commit_revisions
    from italia_corpus.law_history import ROME, ActRevision

    cwd = str(tmp_path)
    for args in (
        ["init", "-b", "main"], ["config", "user.name", "Unità"],
        ["config", "user.email", "test@example.com"], ["commit", "--allow-empty", "-m", "base"],
    ):
        git(args, cwd)
    (tmp_path / "manifest.json").write_text("{}")
    git(["add", "."], cwd)
    tree = git(["write-tree"], cwd).stdout
    parent = git(["rev-parse", "HEAD"], cwd).stdout.strip()
    first = datetime(2026, 3, 10, 15, 30, tzinfo=ROME)
    second = datetime(2026, 6, 10, 15, 30, tzinfo=ROME)
    path = 'atti/atto "è".md'
    revisions = [
        ActRevision(first, "versione", path, "urn:a", "Città", False),
        ActRevision(first, "versione", "atti/b.md", "urn:b", "B\n", False),
        ActRevision(second, "versione", path, "urn:a", "Nuova città.\n", False),
    ]
    head = _commit_revisions(cwd, parent, revisions)
    assert git(["show-ref"], cwd).stdout == f"{parent} refs/heads/main\n"
    assert git(["write-tree"], cwd).stdout == tree
    assert git(["rev-parse", f"{head}~2"], cwd).stdout.strip() == parent
    assert git(["show", f"{head}~1:{path}"], cwd).stdout == "Città"
    assert git(["show", f"{head}:{path}"], cwd).stdout == "Nuova città.\n"
    assert git(["show", f"{head}:atti/b.md"], cwd).stdout == "B\n"
    assert git(["log", "-2", "--format=%aI %cI", head], cwd).stdout.splitlines() == [
        f"{stamp.isoformat()} {stamp.isoformat()}" for stamp in (second, first)
    ]
    assert git(["log", "-1", "--format=%s", f"{head}~1"], cwd).stdout == (
        "atti: 2026-03-10 · 2 atti\n"
    )


def test_same_wording_normalizes_punctuation_spacing_and_rejects_substantive_diffs() -> None:
    from italia_corpus.law_history import same_wording

    def doc(body: str) -> str:
        return f"---\ntitolo: Test\n---\n\n{body}\n"

    # Space added after closing parenthesis + period (e.g. 14G00064 </ins>.I -> </ins>. I).
    assert same_wording(
        doc("((Gli avanzi di gestione)).I sistemi devono dimostrare."),
        doc("((Gli avanzi di gestione)). I sistemi devono dimostrare."),
    )
    # Spacing around other punctuation and delimiters is also wording-equivalent.
    assert same_wording(
        doc("Art.10,comma 1; ( lettera a ) : testo!"),
        doc("Art. 10, comma 1; (lettera a): testo!"),
    )
    # Substantive changes still fail closed: word changes, missing/changed punctuation,
    # and word-boundary changes without intervening punctuation.
    assert not same_wording(
        doc("I sistemi devono dimostrare."),
        doc("I sistemi possono dimostrare."),
    )
    assert not same_wording(
        doc("Art. 10, comma 1."),
        doc("Art. 10; comma 1."),
    )
    assert not same_wording(
        doc("Art. 10."),
        doc("Art. 10"),
    )
    assert not same_wording(
        doc("Entro 10 000 euro."),
        doc("Entro 10000 euro."),
    )
    assert not same_wording(
        doc("di cui al comma 1"),
        doc("dicui al comma 1"),
    )


def test_same_wording_bridges_rendered_akn_num_prefix_and_rejects_mismatch() -> None:
    from italia_corpus.law_history import same_wording

    legacy = "---\ntitolo: Test\n---\n\nLa repubblica riconosce i diritti.\n\nTesto lettera.\n"
    rendered = (
        "---\ntitolo: Test\n---\n\n"
        '<a id="art-1-com1" data-akn-num="1."></a>\n'
        "1. La repubblica riconosce i diritti.\n\n"
        '<a id="art-1-com1-leta" data-akn-num="a)"></a>\n'
        "a) Testo lettera.\n"
    )
    assert same_wording(legacy, rendered)
    # Mismatched num text or changed wording still fails closed.
    assert not same_wording(
        legacy,
        rendered.replace("1. La repubblica", "2. La repubblica"),
    )
    assert not same_wording(
        legacy,
        rendered.replace("riconosce", "garantisce"),
    )


def test_same_wording_normalizes_truncated_repeated_article_heading_and_rejects_mismatch() -> None:
    from italia_corpus.law_history import same_wording

    def doc(body: str) -> str:
        return f"---\ntitolo: Test\n---\n\n{body}\n"

    truncated = (
        '<a id="art-1159-bis" data-akn-name="article"></a>\n'
        "## Art. 1159 bis\n\n"
        "Art. 1159. \n \n"
        "Usucapione speciale per la piccola proprieta' rurale.\n"
    )
    restored = (
        '<a id="art-1159-bis" data-akn-name="article"></a>\n'
        "## Art. 1159 bis\n\n"
        "Art. 1159-bis. \n \n"
        "Usucapione speciale per la piccola proprieta' rurale.\n"
    )
    assert same_wording(doc(truncated), doc(restored))
    # Sub-ordinals (e.g. bis.1) also normalize when the repeated line omits the suffix.
    assert same_wording(
        doc("## Art. 12 bis.1\n\nArt. 12.\n\nTesto.\n"),
        doc("## Art. 12 bis.1\n\nArt. 12-bis.1.\n\nTesto.\n"),
    )
    # Wrong article number, wrong ordinal, non-standalone line, or body prose still fails closed.
    assert not same_wording(
        doc("## Art. 1159 bis\n\nArt. 1160.\n\nTesto.\n"),
        doc("## Art. 1159 bis\n\nArt. 1159-bis.\n\nTesto.\n"),
    )
    assert not same_wording(
        doc("## Art. 1159 bis\n\nArt. 1159-ter.\n\nTesto.\n"),
        doc("## Art. 1159 bis\n\nArt. 1159-bis.\n\nTesto.\n"),
    )
    assert not same_wording(
        doc("## Art. 1159 bis\n\nArt. 1159. Testo inline.\n"),
        doc("## Art. 1159 bis\n\nArt. 1159-bis. Testo inline.\n"),
    )
    assert not same_wording(
        doc("## Art. 1159 bis\n\nArt. 1159-bis.\n\nVedi Art. 1159.\n"),
        doc("## Art. 1159 bis\n\nArt. 1159-bis.\n\nVedi Art. 1159-bis.\n"),
    )
    assert not same_wording(
        doc(truncated),
        doc(restored.replace("rurale", "urbana")),
    )


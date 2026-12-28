from pathlib import Path

import pytest

from italia_corpus.akn import (
    AKN_NS, akn_xml_to_markdown, body_to_markdown, count_akn_articles, parse_akn_xml,
)
from italia_corpus.dataset import ARTICLE, article_records
from italia_corpus.law_history import same_wording
from italia_corpus.normattiva_pipeline import (
    _only_editorial_notes_removed, _restore_agreement_headings,
)
from italia_corpus.refs import RefContext
from italia_corpus.snapshot import _extract_article_rows


def test_attachment_articles_and_editorial_note() -> None:
    xml = (Path(__file__).parent / "fixtures/attachment_articles.akn").read_text()
    root = parse_akn_xml(xml)
    body, stats = body_to_markdown(root, RefContext({}, "atti/a.md"))
    assert body == """<a id="art-1" data-akn-name="article"></a>
## Art. 1.

Testo.

<a id="art-note-all-art-1"></a>
## Art. note-all'art.-1.

Avvertenza.

<a id="statuto-art-29" data-akn-name="article" data-derived="true"></a>
## Art. 29

Art. 29.
Prima disposizione.

<a id="statuto-art-33" data-akn-name="article" data-derived="true"></a>
## Art. 33

Art. 33.
Seconda disposizione.

<a id="allegato-2-statuto-art-1" data-akn-name="article" data-derived="true"></a>
## Art. 1

ALLEGATO 2
Statuto
Art. 1
Terza disposizione.

Vedi Art. 2."""
    assert stats.articles == count_akn_articles(root) == 4
    expected = ["art-1", "statuto-art-29", "statuto-art-33", "allegato-2-statuto-art-1"]
    assert [row["anchor"] for row in article_records({"text": body})] == expected
    assert [row[1] for row in _extract_article_rows("urn:a", body)] == expected
    legacy, old = body_to_markdown(root, RefContext({}, "atti/a.md"), historical=True)
    assert old.articles == 2 and 'data-derived' not in legacy
    assert same_wording("---\n---\n" + body, "---\n---\n" + legacy)
    for changed in ("Art. 33.", "## Art. 33"):
        assert not same_wording(
            "---\n---\n" + body.replace(changed, "## Art. 32"), "---\n---\n" + legacy,
        )


def test_attachment_ids_preserve_existing_fragments_and_native_articles() -> None:
    xml = f"""<akomaNtoso xmlns="{AKN_NS}"><act><attachments>
    <doc name="Statuto - art. I"><mainBody><p>Prima.</p></mainBody></doc>
    <doc name="Statuto-art. I"><mainBody><p>Seconda.</p></mainBody></doc>
    <doc name="Statuto - art. I"><mainBody><p>Terza.</p></mainBody></doc>
    <doc name="Statuto - art. 2"><mainBody><article eId="art_2"><num>2</num></article></mainBody></doc>
    </attachments></act></akomaNtoso>"""
    _, md, stats = akn_xml_to_markdown(xml, {}, "atti/a.md")
    assert [m[1] for m in ARTICLE.finditer(md)] == [
        "statuto-art-i-2", "statuto-art-i", "statuto-art-i-3", "art-2",
    ]
    assert stats.articles == count_akn_articles(parse_akn_xml(xml)) == 4


def test_note_migration_cannot_hide_a_lost_article(tmp_path: Path) -> None:
    old, new = tmp_path / "before", tmp_path / "after"
    first = '<a id="art-1" data-akn-name="article"></a>\n## Art. 1\n'
    second = first.replace("1", "2")
    note = """<a id="art-note-all-art-1" data-akn-name="article"></a>
## Art. note-all'art.-1.
"""
    old.write_text(first + note + second)
    new.write_text(first + second)
    assert _only_editorial_notes_removed(old, new, 3, 2)
    assert not _only_editorial_notes_removed(old, new, 4, 2)
    new.write_text(first)
    assert not _only_editorial_notes_removed(old, new, 3, 1)
    new.write_text(first + second.replace("2", "3"))
    assert not _only_editorial_notes_removed(old, new, 3, 2)
    new.write_text(first + second)
    old.write_text(first + note.replace("## Art. note-all'art.-1.", "## Art. 3") + second)
    assert not _only_editorial_notes_removed(old, new, 3, 2)


@pytest.mark.parametrize("numbers", [(1, 2), (1, 3), (2, 1), (1, 1)])
def test_flat_agreement_requires_matching_order_and_preserves_verified_text(numbers) -> None:
    start = f"""<akomaNtoso xmlns="{AKN_NS}"><act><body>
    <article eId="art_1"><num>Art. 1</num></article></body><attachments>"""
    end = "</attachments></act></akomaNtoso>"
    attachments = "".join(
        f'<doc name="Accordo-art. {n}"><mainBody><p>Stale.</p></mainBody></doc>'
        for n in (1, 2)
    )
    flat = f"""<doc name="Allegato"><mainBody><p>Allegato
ACCORDO
Articolo {numbers[0]}
Primo testo.
Articolo {numbers[1]}
Secondo testo.</p></mainBody></doc>"""
    _, structured, _ = akn_xml_to_markdown(start + attachments + end, {}, "atti/a.md")
    _, verified, stats = akn_xml_to_markdown(start + flat + end, {}, "atti/a.md", "O")
    rendered = _restore_agreement_headings(structured, verified, stats)
    if numbers == (1, 2):
        assert stats.articles == len(stats.article_intervals) == 3
        assert [m[1] for m in ARTICLE.finditer(rendered)] == ["art-1", "accordo-art-1", "accordo-art-2"]
        assert same_wording(rendered, verified)
        assert not same_wording(rendered.replace("Primo", "Nuovo"), verified)
        assert "Stale" not in rendered
    else:
        assert rendered == verified and stats.articles == 1


@pytest.mark.parametrize("notice", [
    "((PROVVEDIMENTO ABROGATO DAL <ref>D.L. 1</ref>))",
    "((IL D.L. 1 HA CONFERMATO L'ABROGAZIONE DEL PRESENTE PROVVEDIMENTO))",
])
def test_explicit_repeal_must_cover_the_whole_act(notice: str) -> None:
    def status(second: str, fmt: str = "V") -> str:
        xml = f"""<akomaNtoso xmlns="{AKN_NS}"><act><body>
        <article><paragraph><content><p>{notice}</p></content></paragraph></article>
        <article><paragraph><content><p>{second}</p></content></paragraph></article>
        </body></act></akomaNtoso>"""
        return akn_xml_to_markdown(xml, {}, "atti/a.md", fmt)[0].stato_atto

    assert status(notice) == "abrogato"
    assert status(notice, "O") == "ignoto"
    assert status("Testo ancora presente.") == "vigente"
    assert status("((ARTICOLO ABROGATO DAL D.L. 1))") == "vigente"


def test_named_attachment_articles_preserve_historical_wording() -> None:
    root = parse_akn_xml((Path(__file__).parent / "fixtures/attachment_tables.akn").read_text())
    body, stats = body_to_markdown(root, RefContext({}, "atti/a.md"))
    assert body == """<a id="art-allegato-1" data-akn-name="article" data-derived="true"></a>
## Art. Allegato 1

Principi contabili.

<a id="art-tabelle" data-akn-name="article" data-derived="true"></a>
## Art. Tabelle

Tabella A. Totale 53."""
    assert stats.articles == count_akn_articles(root) == 2
    legacy, old = body_to_markdown(root, RefContext({}, "atti/a.md"), historical=True)
    assert old.articles == 0
    assert same_wording("---\n---\n" + body, "---\n---\n" + legacy)
    assert not same_wording("---\n---\n" + body.replace("53", "52"), "---\n---\n" + legacy)

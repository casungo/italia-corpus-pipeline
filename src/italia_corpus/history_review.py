"""Reproducible corrections for the audited Normattiva Codici edition."""

from __future__ import annotations

import hashlib
import re
import sqlite3
import zlib
from collections.abc import Callable

from .snapshot import QualityGateError

# Reviewed against the 12 December 2026 release. Never apply the corrections
# blindly to a refreshed archive or to another regulation with a similar title.
PENAL_MEMBER_SHA256 = "148ea8588fa905fc256ca81c44bf1938e684b576c1b0478608a1ed1241b132c8"


def navigation_headings(text: str) -> str:
    """Compare only the separator between a parenthesized rubric and its first paragraph."""
    return re.sub(
        r"(?m)^( *\(\( \([^\n]+?\)\.\)\))\.? *\n(?: *\n)? +(\(\()",
        r"\1\n\2",
        text,
    )


def before_note_404(body: str) -> str:
    # Gazzetta Ufficiale, 1a serie speciale 46, 18 November 2026, judgment 196.
    # Direct exports include the editorial annotation even for earlier queries.
    marker = "\n (404) (355)\n"
    text, count = re.subn(
        r"\n------------\n\nAGGIORNAMENTO \(404\)\n\nSuccessivamente la Corte Costituzionale "
        r"[^\n]+n\. 196 \(in G\.U\. 1ª s\.s\. 18/11/2026, n\. 46\)[^\n]+\n",
        "",
        body,
    )
    if count != 1 or body.count(marker) != 1:
        raise QualityGateError("Unexpected layout of judgment 196/2026")
    return text.replace(marker, "\n (355)\n")


def _article_586(body: str) -> str:
    marker = '<a id="art-586" data-akn-name="article"></a>'
    if body.count(marker) != 1:
        raise QualityGateError("Missing or repeated article 586")
    return marker + body.split(marker)[1].split("<a id=", 1)[0]


def _digest(body: str) -> str:
    return hashlib.sha256(body.encode()).hexdigest()


def review_penal(
    db: sqlite3.Connection,
    active: list[tuple],
    direct: Callable[[str], tuple[str, str]],
    current_digest: str,
    until: str,
) -> dict:
    """Verify the text on both sides of each change before reconstructing it."""
    code = "030U1398"
    evidence = {}

    def read(day: str) -> str:
        text, digest = direct(day)
        evidence[f"{code}-{day}.xml"] = digest
        return text

    october = ("2026-10-23", "2026-10-31")
    if [v[0] for v in active[-3:]] != ["2026-09-30", *october] or len(
        {v[3] for v in active[-3:]}
    ) != 1:
        raise QualityGateError("Unexpected sequence of Penal Code versions")
    september = before_note_404(read("2026-10-22"))
    first = before_note_404(read(october[0]))
    last = before_note_404(read(october[1]))
    annotated = read("2026-11-18")
    if (
        active[-3][3] != _digest(september)
        or first != before_note_404(read("2026-10-30"))
        or _digest(last) != current_digest
        or last != before_note_404(annotated)
        or last != before_note_404(read("2026-11-17"))
        or annotated != read(until)
    ):
        raise QualityGateError("Conflicting dated exports for the Penal Code")

    # The 1970 export differs from the baseline in precisely one word. Carry
    # that reading forward only while the whole article is byte-identical.
    baseline = max(v for v in active if v[0] <= "1970-01-01")
    original = db.execute("SELECT markdown FROM versions WHERE rowid=?", (baseline[4],)).fetchone()
    body = zlib.decompress(original[0]).decode().split("\n---\n", 1)[1][:-1]
    direct_base = read("1970-01-01")
    old, new = _article_586(body), _article_586(direct_base)
    if (
        old == new
        or old.replace("fatto prevenuto come", "fatto preveduto come") != new
        or body.replace(old, new) != direct_base
    ):
        raise QualityGateError("Unexpected changes to article 586 in the 1970 export")

    def reviewed(version: tuple, text: str, source_day: str | None = None) -> tuple:
        day, _, event, _, rowid, _ = version
        member, urn, sha, blob = db.execute(
            "SELECT member,urn,source_sha256,markdown FROM versions WHERE rowid=?", (rowid,)
        ).fetchone()
        header = zlib.decompress(blob).decode().split("\n---\n", 1)[0]
        if source_day:
            member = f"{code}-{source_day}.xml"
            sha = evidence[member]
        if source_day == "2026-11-18":
            day, event = source_day, "nota editoriale"
        md = (header + "\n---\n" + text + "\n").encode()
        digest = hashlib.sha256(md).hexdigest()
        articles = text.count('data-akn-name="article"')
        if not articles:
            raise QualityGateError("No articles in reviewed text")
        archive = "direct" if source_day else "Codici-M+586"
        cursor = db.execute(
            "INSERT OR REPLACE INTO versions(archive,member,code,urn,day,event,articles,"
            "source_sha256,body_sha256,markdown_sha256,markdown) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
            (
                archive,
                member,
                code,
                urn,
                day,
                event,
                articles,
                sha,
                _digest(text),
                digest,
                zlib.compress(md, 1),
            ),
        )
        return (day, code, event, _digest(text), cursor.lastrowid, digest)

    changes = 0
    for i, version in enumerate(active):
        if not baseline[0] <= version[0] < "2026-04-08":
            continue
        blob = db.execute("SELECT markdown FROM versions WHERE rowid=?", (version[4],)).fetchone()[
            0
        ]
        text = zlib.decompress(blob).decode().split("\n---\n", 1)[1][:-1]
        if _article_586(text) != old:
            raise QualityGateError(f"Unexpected article 586 on {version[0]}")
        active[i] = reviewed(version, text.replace(old, new))
        changes += 1
    active[-2] = reviewed(active[-2], first, october[0])
    active[-1] = reviewed(active[-1], last, october[1])
    active.append(reviewed(active[-1], annotated, "2026-11-18"))
    return {
        "selected": "direct",
        "direct": evidence,
        "article_586_versions": changes,
        "restored_versions": list(october),
        "note_404_publication": "2026-11-18",
    }

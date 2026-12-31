"""Reconstruct dated versions between two validated Git snapshots."""

from __future__ import annotations

import re
import sqlite3
import json
import hashlib
from contextlib import ExitStack, closing
from collections.abc import Callable
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

from .akn import NS, _iso_date, _slug, akn_xml_to_markdown, parse_akn_xml
from .config import logger
from .converter import Candidate, ConversionReport, discover_candidate
from .frontmatter import parse_frontmatter
from .snapshot import QualityGateError
from .supplemental import GAZZETTA_COLLECTION, NORMATTIVA_COLLECTION, OPENDATA_COLLECTION

ROME = ZoneInfo("Europe/Rome")

# Acts imported by the supplemental channel are fail-closed at acquisition
# (identity, wording source and article gates) and are deliberately outside
# the dated verified history: the snapshot commit is their record.
_SUPPLEMENTAL_COLLECTIONS = frozenset({
    NORMATTIVA_COLLECTION, GAZZETTA_COLLECTION, OPENDATA_COLLECTION,
})


@dataclass(frozen=True)
class ActRevision:
    when: datetime
    event: str
    path: str
    urn: str
    markdown: str
    day_only: bool = True

    @property
    def stamp(self) -> str:
        return self.when.date().isoformat() if self.day_only else self.when.isoformat()


def _publication(value: str | None) -> datetime | None:
    if not value:
        return None
    if _iso_date(value):
        return datetime.combine(date.fromisoformat(value), time.min, ROME)
    try:
        stamp = datetime.fromisoformat(value)
    except ValueError:
        return None
    return stamp.astimezone(ROME) if stamp.tzinfo else None


def _body(markdown: str) -> str:
    # Frontmatter, anchor attributes and link destinations can change on a re-render.
    body = markdown.partition("\n---\n")[2]
    # Only the renderer-added label is synthetic. The original XML paragraph
    # (including its own article number) must still match the verified wording.
    if 'data-derived="true"' in body:
        def derived_label(match: re.Match[str]) -> str:
            anchor, number = match.groups()
            suffix = f"art-{_slug(number)}"
            if re.search(rf"(?:^|-){suffix}(?:-\d+)?$", anchor):
                return ""
            return match[0]

        body = re.sub(
            r'<a id="([^"]+)" data-akn-name="article" data-derived="true"></a>\n'
            r'#{2,6} Art\. ([A-Za-z0-9./ -]+)\n\n', derived_label, body,
        )
    if 'data-akn-num="' in body:
        def rendered_num(match: re.Match[str]) -> str:
            num, rest = match.groups()
            if rest == num:
                return ""
            if rest.startswith(num + " "):
                return rest[len(num) + 1:]
            return match[0]

        body = re.sub(
            r'<a [^>]*data-akn-num="([^"]+)"[^>]*></a>\n([^\n]+)',
            rendered_num,
            body,
        )
    return re.sub(r"\]\([^)]+\)", "]", re.sub(r"<a [^>]+></a>", "", body)).strip()


_LATIN_ORDINAL = (
    r"bis|ter|quater|quinquies|sexies|septies|octies|novies|nonies|"
    r"decies|undecies|duodecies|terdecies|quaterdecies|quindecies|"
    r"sexdecies|septiesdecies|duodevicies|undevicies|vicies"
)
_TRUNCATED_REPEATED_ARTICLE_HEADING = re.compile(
    rf"(?im)^(#{{2,6}} Art\. (\d+)[ -]((?:{_LATIN_ORDINAL})(?:\.\d+)?)[ \t]*(?:\n[ \t]*)+)"
    r"Art\. \2(\.?)[ \t]*$"
)


def _plain(body: str) -> str:
    """Content-only text, stable across renderer versions.

    Takes the ``_body`` form. Renderer evolution and Normattiva re-exports
    legitimately reformat whitespace and markup around the same legal text
    (table cells gained ``<br>`` glue and ``\\|`` escaping, ``<sup>``/``<sub>``
    became tags, whitespace runs move, Normattiva channels vary spacing
    around ``«quoted passages»``, ``[linked]`` citations, parentheses, and
    punctuation such as ``)).I`` vs ``)). I``, and attached-article exports
    may truncate or restore the Latin ordinal on a standalone repeated
    ``Art. N.`` line immediately under ``## Art. N <ordinal>``). Comparisons
    between a stored verified version and a file rendered at another time must
    judge the wording, not the markup or punctuation spacing: every word,
    number, word boundary, and punctuation mark still compares equal-or-not,
    so a reworded act keeps failing.
    """
    body = _TRUNCATED_REPEATED_ARTICLE_HEADING.sub(r"\1Art. \2-\3\4", body)
    body = re.sub(r"</?su[bp]>", "", body)
    body = body.replace("<br>", " ").replace("\\|", "|")
    body = re.sub(r"\s+", " ", body).strip()
    return re.sub(r"\s*([«»\[\]().,;:!?])\s*", r"\1", body)


def _act_key(candidate: Candidate) -> tuple[str, str, str]:
    """Identity the verified history records for a snapshot act."""
    fm = candidate.metadata
    published = _publication(fm.data_pubblicazione)
    if published:
        publication = published.date().isoformat()
    else:
        from .history import _identity

        publication, _, _ = _identity(candidate.member_name or candidate.xml_path.name)
    return (fm.urn or "", fm.codice_redazionale or "", publication)


def same_wording(first: str, second: str) -> bool:
    """True when two markdown renditions carry the same legal wording."""
    return _plain(_body(first)) == _plain(_body(second))


def _starts_on_entry(
    candidate: Candidate, day: date, fetch: Callable[[str, str], bytes], published: date
) -> bool:
    """Check the official preface when the lifecycle omits entryIntoForce."""
    source = f"{published}_{candidate.metadata.codice_redazionale}_V.xml"
    raw = fetch(source, day.isoformat())
    direct = discover_candidate(candidate.collection, "V", source, raw, ConversionReport())
    if (
        not direct
        or not direct.content
        or direct.metadata.urn != candidate.metadata.urn
        or direct.metadata.codice_redazionale != candidate.metadata.codice_redazionale
        or direct.metadata.data_pubblicazione != published.isoformat()
        or direct.metadata.versione_data != day.isoformat()
    ):
        return False
    root = parse_akn_xml(direct.content)
    for note in root.findall("./akn:act/akn:preface//akn:authorialNote", NS):
        text = " ".join("".join(note.itertext()).split())
        if re.fullmatch(
            rf"Entrata in vigore [^:]+: 0?{day.day}[-/]0?{day.month}[-/]{day.year}\.?",
            text,
            re.IGNORECASE,
        ):
            return True
    return False


def _historical_version(
    candidate: Candidate,
    published: date,
    query: date,
    urn_index: dict[str, str],
    fetch: Callable[[str, str], bytes],
) -> tuple[date, str]:
    fm = candidate.metadata
    path = candidate.repo_path
    source = f"{published}_{fm.codice_redazionale}_V.xml"
    raw = fetch(source, query.isoformat())
    prior = discover_candidate(candidate.collection, "V", source, raw, ConversionReport())
    if (
        not prior
        or not prior.content
        or prior.metadata.urn != fm.urn
        or (
            prior.metadata.codice_redazionale != fm.codice_redazionale
            or prior.metadata.data_pubblicazione != published.isoformat()
            or not prior.metadata.versione_data
            or not prior.source_articles
        )
    ):
        raise QualityGateError(f"{path}: invalid historical AKN for {query}")
    day = date.fromisoformat(prior.metadata.versione_data)
    if not published <= day <= query:
        raise QualityGateError(f"{path}: inconsistent version {day} for {query}")
    _, markdown, stats = akn_xml_to_markdown(prior.content, urn_index, path, "V")
    if stats.articles != prior.source_articles or not _body(markdown):
        raise QualityGateError(f"{path}: incomplete historical render for {day}")
    return day, markdown


def act_revisions(
    candidate: Candidate,
    before: str,
    after: str,
    since: date,
    until: date,
    urn_index: dict[str, str],
    fetch: Callable[[str, str], bytes],
) -> list[ActRevision]:
    fm = candidate.metadata
    path = candidate.repo_path
    urn = fm.urn
    if not urn or fm.fonte != "Normattiva":
        return []
    previous = parse_frontmatter(before, path) if before else {}
    if before and previous.get("urn") != urn:
        return []
    old_version = _iso_date(previous.get("versione_data"))
    version = _iso_date(fm.versione_data)
    same_text = _body(before) == _body(after)
    if same_text and not (old_version and version and version > old_version):
        return []
    publication = _publication(fm.data_pubblicazione)
    day_only = not publication or bool(_iso_date(fm.data_pubblicazione))
    if not publication:
        # The ZIP member encodes the Gazzetta date. Never infer it from the act date.
        prefix = Path(candidate.source).name.split("_")
        if len(prefix) >= 3 and prefix[1] == fm.codice_redazionale:
            publication = _publication(prefix[0])
    published = publication.date() if publication else None
    if candidate.source_format == "O" and not before and publication:
        if since <= publication.date() <= until:
            return [ActRevision(publication, "pubblicazione", path, urn, after, day_only)]
        return []
    if candidate.source_format != "V":
        return []
    if version:
        day = date.fromisoformat(version)
    elif published and published <= until and (before or published >= since):
        day, direct = _historical_version(candidate, published, until, urn_index, fetch)
        if _body(direct) != _body(after):
            logger.warning("%s: undated snapshot differs from direct export", path)
            return []
    else:
        return []
    if old_version:
        # A collection may deliver an update after the previous synchronization.
        since = min(since, date.fromisoformat(old_version) + timedelta(days=1))
    if day > until or day < since or (old_version and day.isoformat() <= old_version):
        return []

    revisions = []
    markdown = after
    while day >= since:
        if published and day < published:
            raise QualityGateError(f"{path}: version precedes publication")
        if not before and publication and day == published:
            revisions.append(
                ActRevision(publication, "pubblicazione", path, urn, markdown, day_only)
            )
            break
        revisions.append(
            ActRevision(datetime.combine(day, time.min, ROME), "versione", path, urn, markdown)
        )
        if day == since or not published:
            break
        # Asking for the preceding day jumps directly to the preceding version.
        query = day - timedelta(days=1)
        if query < published or (old_version and query.isoformat() <= old_version):
            break
        if not before and (
            fm.entrata_in_vigore == day.isoformat()
            or (not fm.entrata_in_vigore and _starts_on_entry(candidate, day, fetch, published))
        ):
            break
        day, markdown = _historical_version(candidate, published, query, urn_index, fetch)
        if day < since or (old_version and day.isoformat() <= old_version):
            break
        if not old_version and _body(markdown) == _body(before):
            break
    if same_text and all(_body(r.markdown) == _body(before) for r in revisions):
        return []
    return list(reversed(revisions))


def _verified_text(
    db: sqlite3.Connection, identity: tuple[str, str, str], body: str
) -> bool:
    """True when the versions table vouches for this exact wording.

    The dated timeline starts at 1970 and keeps one event per text change, so
    an act's original text (or an unchanged re-render of it) can have no event
    while the versions table still vouches for the same wording.
    """
    from .history import decompress_markdown_blob, has_markdown_blobs_table

    plain = _plain(body)
    if has_markdown_blobs_table(db):
        rows = db.execute(
            "SELECT COALESCE(v.markdown, b.data) FROM versions v "
            "LEFT JOIN markdown_blobs b ON b.sha256 = v.markdown_sha256 "
            "WHERE (v.urn=? AND v.code=? AND v.publication=?) "
            "OR (v.archive IN ('direct','Codici-M+586') AND v.urn=? AND v.code=?)",
            (*identity, identity[0], identity[1]),
        )
    else:
        rows = db.execute(
            "SELECT markdown FROM versions WHERE urn=? AND code=? AND publication=? "
            "OR (archive IN ('direct','Codici-M+586') AND urn=? AND code=?)",
            (*identity, identity[0], identity[1]),
        )
    return any(
        blob is not None and _plain(_body(decompress_markdown_blob(blob).decode())) == plain
        for (blob,) in rows
    )


def _verified_revisions(
    db: sqlite3.Connection,
    events: list[tuple[str, str, str]],
    path: str,
    identity: tuple[str, str, str],
    before_body: str | None,
    after_body: str,
    until: date,
) -> list[ActRevision]:
    """Use only the suffix after the previous snapshot's verified text."""
    from .history import decompress_markdown_blob, event_time, has_markdown_blobs_table
    from .history_review import BASELINE_EXCEPTIONS

    use_blobs = has_markdown_blobs_table(db)
    plain_before = _plain(before_body) if before_body is not None else None
    plain_after = _plain(after_body)
    baseline_cutoff: date | None = None
    if before_body is not None:
        audited = BASELINE_EXCEPTIONS.get(
            (identity[0], identity[1], hashlib.sha256(before_body.encode()).hexdigest())
        )
        if audited is not None and audited.expires >= datetime.now(ROME).date():
            baseline_cutoff = date.fromisoformat(audited.after_day)
    revisions: list[ActRevision] = []
    for index, (day, event, digest) in enumerate(
        sorted(events, key=lambda e: event_time(e[0]), reverse=True)
    ):
        when = event_time(day)
        if when.date() > until:
            raise QualityGateError(f"{path}: history is newer than snapshot")
        if use_blobs:
            row = db.execute(
                "SELECT COALESCE(v.markdown, b.data) FROM versions v "
                "LEFT JOIN markdown_blobs b ON b.sha256 = v.markdown_sha256 "
                "WHERE v.markdown_sha256=? AND v.urn=? AND v.code=? "
                "AND (v.publication=? OR v.archive IN ('direct','Codici-M+586'))",
                (digest, *identity),
            ).fetchone()
        else:
            row = db.execute(
                "SELECT markdown FROM versions WHERE markdown_sha256=? AND urn=? AND code=? "
                "AND (publication=? OR archive IN ('direct','Codici-M+586'))",
                (digest, *identity),
            ).fetchone()
        if not row or row[0] is None:
            raise QualityGateError(f"{path}: missing verified version on {day}")
        raw = decompress_markdown_blob(row[0])
        if hashlib.sha256(raw).hexdigest() != digest:
            raise QualityGateError(f"{path}: corrupted verified version on {day}")
        markdown = raw.decode()
        body = _plain(_body(markdown))
        if index == 0 and body != plain_after:
            raise QualityGateError(f"{path}: snapshot differs from verified history")
        if plain_before is not None and body == plain_before:
            break
        if baseline_cutoff is not None and when.date() <= baseline_cutoff:
            logger.warning(
                "BASELINE_EXCEPTION %s: stopping at audited %s baseline (%d revisions)",
                path, baseline_cutoff.isoformat(), len(revisions),
            )
            break
        revisions.append(ActRevision(when, event, path, identity[0], markdown, len(day) == 10))
    else:
        if before_body is None:
            # A brand-new act needs either a verified event trail or wording
            # the versions table vouches for: a pre-1970 act re-rendered on a
            # new path has no event while its text stays a verified version.
            if not revisions and not _verified_text(db, identity, after_body):
                raise QualityGateError(f"{path}: cannot connect snapshot to verified history")
        elif baseline_cutoff is not None:
            if not revisions and not _verified_text(db, identity, after_body):
                raise QualityGateError(f"{path}: snapshot differs from verified history")
            logger.warning(
                "BASELINE_EXCEPTION %s: accepted audited %s baseline (%d revisions)",
                path, baseline_cutoff.isoformat(), len(revisions),
            )
        elif not _verified_text(db, identity, before_body):
            raise QualityGateError(f"{path}: cannot connect snapshot to verified history")
        elif not revisions and plain_after != plain_before and not _verified_text(db, identity, after_body):
            raise QualityGateError(f"{path}: snapshot differs from verified history")
    return list(reversed(revisions))


def snapshot_revisions(
    canonical: list[Candidate],
    carried: dict[str, str],
    baseline: Path,
    snapshot: Path,
    previous: dict | None,
    manifest: dict,
    fetch: Callable[[str, str], bytes],
    *,
    history_root: Path | None = None,
) -> list[ActRevision]:
    if not previous or not previous.get("coverage_date") or not previous.get("files"):
        return []
    since = date.fromisoformat(previous["coverage_date"])
    until = date.fromisoformat(manifest["coverage_date"])
    preserved = set(carried.values())
    changed = []
    for candidate in canonical:
        path = candidate.repo_path
        if path in preserved or previous["files"].get(path) == manifest["files"].get(path):
            continue
        changed.append(candidate)
    revisions = []
    verified: dict[tuple[str, str, str], list[tuple[str, str, str]]] = {}
    index = {}
    if history_root:
        verified = {
            _act_key(c): [] for c in changed if c.metadata.fonte == "Normattiva"
        }
        state = json.loads((history_root / "state.json").read_text())
        publications = state.get("publications", {})
        for key, (urn, _, digest) in state["events"].items():
            stem, day, event = key.split("/", 2)
            identity = (urn, stem.split("-", 1)[0], publications.get(stem, ""))
            if identity in verified:
                verified[identity].append((day, event, digest))
        del state
    else:
        index = {c.metadata.urn or "": c.repo_path for c in canonical}
        index.update(carried)

    with ExitStack() as stack:
        db = None
        for candidate in changed:
            path = candidate.repo_path
            old = baseline / path
            before = old.read_text(encoding="utf-8") if old.exists() else ""
            after = (snapshot / path).read_text(encoding="utf-8")
            if history_root and candidate.metadata.fonte == "Normattiva":
                if candidate.collection in _SUPPLEMENTAL_COLLECTIONS:
                    continue
                before_body, after_body = _body(before), _body(after)
                if before_body == after_body:
                    continue
                if db is None:
                    db = stack.enter_context(
                        closing(sqlite3.connect(history_root / "history.sqlite"))
                    )
                    db.execute(
                        "CREATE INDEX IF NOT EXISTS by_markdown ON versions(markdown_sha256)"
                    )
                    db.execute(
                        "CREATE INDEX IF NOT EXISTS versions_identity ON versions(urn, code, publication)"
                    )
                identity = _act_key(candidate)
                revisions.extend(
                    _verified_revisions(
                        db,
                        verified[identity],
                        path,
                        identity,
                        before_body if before else None,
                        after_body,
                        until,
                    )
                )
            else:
                revisions.extend(
                    act_revisions(candidate, before, after, since, until, index, fetch)
                )
    # Only originals that the pipeline already includes in Git belong in this history.
    for path in manifest.get("gazzetta", {}).get("files", []):
        relative = Path(path)
        if not relative.is_relative_to("originals") or ".." in relative.parts:
            raise QualityGateError(f"invalid Gazzetta path: {path}")
        if (baseline / path).exists():
            continue
        markdown = (snapshot / path).read_text(encoding="utf-8")
        metadata = parse_frontmatter(markdown, path)
        value = metadata.get("data_pubblicazione")
        publication = _publication(value)
        if (
            publication
            and since <= publication.date() <= until
            and metadata.get("fonte") == "Gazzetta Ufficiale"
            and metadata.get("fonte_versione") == "originale"
            and metadata.get("urn", "").startswith("urn:gu:")
        ):
            revisions.append(
                ActRevision(
                    publication,
                    "pubblicazione",
                    path,
                    metadata["urn"],
                    markdown,
                    bool(_iso_date(value)),
                )
            )
    logger.info("Reconstructed %d dated act revisions", len(revisions))
    return sorted(revisions, key=lambda revision: (revision.when, revision.path))

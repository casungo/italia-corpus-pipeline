"""Snapshot validation, manifests and deterministic distribution artifacts."""

from __future__ import annotations

import hashlib
import io
import json
import os
import re
import shutil
import sqlite3
import stat
import tarfile
import time
from collections import Counter, deque
from collections.abc import Callable, Iterator
from concurrent.futures import Future, ProcessPoolExecutor, ThreadPoolExecutor
from contextlib import ExitStack, closing, contextmanager
from datetime import date, datetime, timezone
from pathlib import Path, PurePosixPath
from typing import BinaryIO, cast
from zipfile import ZipFile, ZipInfo

from .source_conditions import SOURCE_CONDITIONS_BYTES
from .config import WORKER_PROCESSES, logger
from .converter import Candidate, ConversionReport, SnapshotDeadlineReached, worker_mp_context
from .frontmatter import MissingFrontmatterError, ParseError, parse_frontmatter

SCHEMA_VERSION = 4
_MD_LINK_RE = re.compile(r"\[([^\[\]]*)\]\(([^)\s]+)\)")
MAX_VERIFIED_INTERNAL_LINK_DROP_RATIO = 0.01
MAX_VERIFIED_INTERNAL_LINK_DROP_DOCS = 250
MIN_VERIFIED_INTERNAL_LINK_DROP_FLOOR = 500


class QualityGateError(RuntimeError):
    pass


def sha256_file(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def safe_zip_members(zf: ZipFile) -> list[ZipInfo]:
    """Return regular ZIP members after rejecting traversal and symlinks."""
    members = []
    for member in zf.infolist():
        path = PurePosixPath(member.filename.replace("\\", "/"))
        mode = member.external_attr >> 16
        if path.is_absolute() or ".." in path.parts or stat.S_ISLNK(mode):
            raise QualityGateError(f"unsafe ZIP member: {member.filename!r}")
        if not member.is_dir():
            members.append(member)
    return members


def safe_extract_zip(zf: ZipFile, destination: Path) -> None:
    """Extract regular ZIP members without zip-slip or symlink traversal."""
    root = destination.resolve()
    members = safe_zip_members(zf)
    for member in members:
        path = PurePosixPath(member.filename.replace("\\", "/"))
        target = (root / Path(*path.parts)).resolve()
        if not target.is_relative_to(root):
            raise QualityGateError(f"unsafe ZIP member: {member.filename!r}")
        if member.is_dir():
            target.mkdir(parents=True, exist_ok=True)
        else:
            target.parent.mkdir(parents=True, exist_ok=True)
            with zf.open(member) as source, target.open("wb") as dest:
                shutil.copyfileobj(source, dest)


def _allowed_regressions(path: Path | None) -> list[dict]:
    if not path or not path.exists():
        return []
    try:
        rows = json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise QualityGateError(f"invalid quality exceptions: {path}") from exc
    if not isinstance(rows, list):
        raise QualityGateError("quality exceptions must be a list")
    active = []
    today = date.today()
    for index, row in enumerate(rows):
        error = QualityGateError(f"invalid quality exception at index {index}")
        if not isinstance(row, dict) or any(
            not isinstance(row.get(key), str) or not row[key].strip()
            for key in ("metric", "collection", "reason", "expires")
        ):
            raise error
        try:
            expiry = date.fromisoformat(row["expires"])
        except ValueError as exc:
            raise error from exc
        if expiry.isoformat() != row["expires"]:
            raise error
        expected = row.get("expected_value")
        if isinstance(expected, list):
            if not expected or any(not isinstance(v, str) or not v.strip() for v in expected):
                raise error
        elif type(expected) is not int or expected < 0:
            raise error
        if "message" in row and (
            not isinstance(row["message"], str) or not row["message"].strip()
        ):
            raise error
        if expiry >= today:
            active.append(row)
    return active


def _is_allowed(rows: list[dict], metric: str, collection: str, actual: int) -> bool:
    return any(
        row.get("metric") == metric
        and row.get("collection") == collection
        and row.get("expected_value") == actual
        for row in rows
    )


def _error_is_allowed(rows: list[dict], metric: str, collection: str, source: str) -> bool:
    return any(
        row.get("metric") == metric
        and row.get("collection") == collection
        and isinstance(row.get("expected_value"), list)
        and any(str(value) in source for value in row["expected_value"])
        for row in rows
    )


def _allowed_error_indexes(rows: list[dict], errors: list) -> set[int]:
    allowed = {
        index for index, error in enumerate(errors)
        if _error_is_allowed(rows, error.metric, error.collection, error.source)
    }
    for row in rows:
        expected = row.get("expected_value")
        message = row.get("message")
        if not isinstance(expected, int) or not message:
            continue
        matches = {
            index for index, error in enumerate(errors)
            if error.metric == row.get("metric")
            and error.collection == row.get("collection")
            and message in error.message
        }
        if len(matches) == expected:
            allowed.update(matches)
    return allowed


def _split_markdown_body(markdown: str) -> str | None:
    if not markdown.startswith("---"):
        return None
    end = markdown.find("\n---", 3)
    if end == -1:
        return None
    nl = markdown.find("\n", end + 4)
    return markdown[nl + 1:] if nl != -1 else ""


def _analyze_markdown_links(body: str) -> tuple[int, int, str, dict[str, list[int]]]:
    internal = 0
    external = 0
    plain_parts: list[str] = []
    lines_by_plain: dict[str, list[int]] = {}
    for line in body.splitlines():
        stripped = line.strip()
        if not stripped or (stripped.startswith("<a ") and stripped.endswith("</a>")):
            continue
        line_internal = 0
        for match in _MD_LINK_RE.finditer(stripped):
            if match.group(2).startswith(("http://", "https://")):
                external += 1
            else:
                internal += 1
                line_internal += 1
        plain = " ".join(_MD_LINK_RE.sub(r"\1", stripped).split())
        if plain:
            plain_parts.append(plain)
            lines_by_plain.setdefault(plain, []).append(line_internal)
    for counts in lines_by_plain.values():
        counts.sort()
    return internal, external, "\n".join(plain_parts), lines_by_plain


def audit_upstream_internal_link_drops(
    source_dir: Path,
    snapshot: Path,
    report: ConversionReport,
    previous: dict,
) -> dict[str, int]:
    """Verify per-document internal link drops caused strictly by upstream vigente text changes.

    A document's internal link drop is verified only when:
    - Its content hash changed relative to the previous snapshot.
    - Both published and new versions are ``fonte_versione: vigente`` (no format downgrade).
    - The new render has zero unresolved links and matches its parsed Markdown link counts.
    - Net total links also decreased (internal-to-external downgrades yield zero credit).
    - Plain text genuinely changed and no surviving unchanged line lost internal links.
    """
    previous_files = previous.get("files")
    if not isinstance(previous_files, dict):
        return {}
    verified: dict[str, int] = {}
    for path, new_hash in report.hashes.items():
        old_hash = previous_files.get(path)
        if old_hash is None or old_hash == new_hash:
            continue
        link_stats = report.document_links.get(path)
        if link_stats is None:
            continue
        new_internal, new_external, new_unresolved = link_stats
        if new_unresolved > 0:
            continue
        old_file = source_dir / path
        new_file = snapshot / path
        if not old_file.is_file() or not new_file.is_file():
            continue
        old_md = old_file.read_text(encoding="utf-8")
        new_md = new_file.read_text(encoding="utf-8")
        try:
            old_fm = parse_frontmatter(old_md, old_file)
            new_fm = parse_frontmatter(new_md, new_file)
        except (MissingFrontmatterError, ParseError):
            continue
        if (
            old_fm.get("fonte_versione") != "vigente"
            or new_fm.get("fonte_versione") != "vigente"
        ):
            continue
        old_body = _split_markdown_body(old_md)
        new_body = _split_markdown_body(new_md)
        if old_body is None or new_body is None:
            continue
        old_internal, old_external, old_plain, old_lines = _analyze_markdown_links(old_body)
        parsed_new_internal, parsed_new_external, new_plain, new_lines = _analyze_markdown_links(
            new_body
        )
        if parsed_new_internal != new_internal or parsed_new_external != new_external:
            continue
        internal_drop = old_internal - new_internal
        total_drop = (old_internal + old_external) - (new_internal + new_external)
        verified_drop = min(internal_drop, total_drop)
        if verified_drop <= 0 or old_plain == new_plain:
            continue
        stripped = False
        for plain_line, old_counts in old_lines.items():
            new_counts = new_lines.get(plain_line)
            if not new_counts:
                continue
            shared = min(len(old_counts), len(new_counts))
            if any(
                new_count < old_count
                for old_count, new_count in zip(old_counts[:shared], new_counts[-shared:])
            ):
                stripped = True
                break
        if stripped:
            continue
        verified[path] = verified_drop
    return verified


def validate_report(report: ConversionReport, previous: dict | None = None,
                    exceptions_path: Path | None = None) -> None:
    allowed = _allowed_regressions(exceptions_path)
    failures: list[str] = []
    allowed_error_indexes = _allowed_error_indexes(allowed, report.errors)
    unallowed = [
        error for index, error in enumerate(report.errors)
        if index not in allowed_error_indexes
    ]
    accounted_skips = sum(
        1 for error in report.errors if error.metric in {"invalid_xml", "render_error"}
    )
    if report.skipped > accounted_skips:
        failures.append(f"{report.skipped - accounted_skips} skipped XML lack an error record")
    if unallowed:
        failures.append(f"{report.skipped} XML skipped, {len(unallowed)} unexcepted errors")
        failures.extend(f"{error.source}: {error.message}" for error in unallowed[:20])
    if report.converted != report.urns or report.converted != report.editorial_codes:
        failures.append("not every document has one URN and editorial code")
    if report.converted == 0:
        failures.append("empty corpus")
    if previous:
        old = previous.get("counts", {})
        prior_internal = int(old.get("internal_links", 0))
        prior_external = int(old.get("external_links", 0))
        prior_unresolved = int(old.get("unresolved_links", 0))
        if (
            report.unresolved_links > prior_unresolved
            and not _is_allowed(allowed, "unresolved_links", "*", report.unresolved_links)
        ):
            failures.append(
                f"unresolved_links increased from {prior_unresolved} to {report.unresolved_links}"
            )
        verified_drops = report.verified_internal_link_drops
        valid_verified_drops = (
            bool(verified_drops)
            and all(type(value) is int and value > 0 for value in verified_drops.values())
        )
        verified_drop_total = sum(verified_drops.values()) if valid_verified_drops else 0
        max_auto_drop = max(
            MIN_VERIFIED_INTERNAL_LINK_DROP_FLOOR,
            int(prior_internal * MAX_VERIFIED_INTERNAL_LINK_DROP_RATIO),
        )
        effective_verified_drop = (
            verified_drop_total
            if (
                verified_drop_total > 0
                and report.unresolved_links <= prior_unresolved
                and len(verified_drops) <= MAX_VERIFIED_INTERNAL_LINK_DROP_DOCS
                and verified_drop_total <= max_auto_drop
            )
            else 0
        )
        checks = {
            "acts": (report.converted, int(old.get("acts", 0))),
            "articles": (report.articles, int(old.get("articles", 0))),
        }
        for metric, (new, prior) in checks.items():
            if new < prior and not _is_allowed(
                allowed, metric, "*", new
            ):
                failures.append(f"{metric} regressed from {prior} to {new}")
        if (
            report.internal_links < prior_internal - effective_verified_drop
            and not _is_allowed(allowed, "internal_links", "*", report.internal_links)
        ):
            failures.append(
                f"internal_links regressed from {prior_internal} to {report.internal_links}"
            )
        external_growth = report.external_links - prior_external
        internal_growth = report.internal_links - prior_internal
        adjusted_internal_growth = internal_growth + effective_verified_drop
        if (
            external_growth > 0
            and adjusted_internal_growth < external_growth
            and not _is_allowed(allowed, "external_links", "*", report.external_links)
        ):
            failures.append(
                f"external_links increased from {prior_external} to {report.external_links} "
                f"while internal_links grew by only {internal_growth}"
            )
        previous_files = previous.get("files", {})
        missing = [path for path in previous_files if path not in report.hashes]
        if missing and not _is_allowed(allowed, "removed_files", "*", len(missing)):
            for path in missing:
                failures.append(f"previous document disappeared: {path} ({previous_files[path][:12]})")
        from .supplemental import OPENDATA_COLLECTION

        for collection, counts in previous.get("by_collection", {}).items():
            # Residual gap-filler naturally shrinks whenever predefined collections absorb an act;
            # global acts, articles and removed_files gates still fail closed on any lost act.
            if collection == OPENDATA_COLLECTION:
                continue
            current = report.collections.get(collection, {})
            for metric in ("xml_received", "converted", "articles"):
                old_value = int(counts.get(metric, 0))
                new_value = int(current.get(metric, 0))
                if new_value < old_value and not _is_allowed(
                    allowed, metric, collection, new_value
                ):
                    failures.append(
                        f"{collection}.{metric} regressed from {old_value} to {new_value}"
                    )
    if failures:
        raise QualityGateError("quality gate failed:\n- " + "\n- ".join(failures))


def validate_required_coverage(
    report: ConversionReport, requirements_path: Path, snapshot: Path | None = None,
) -> list[str]:
    config = json.loads(requirements_path.read_text(encoding="utf-8"))
    failures = []
    for requirement in config.get("required", []):
        path = f"atti/{requirement['codice_redazionale']}.md"
        if urn := requirement.get("urn"):
            match = next((p for p, value in report.document_urns.items() if value == urn), None)
            if match is None:
                failures.append(f"required URN missing: {urn}")
                continue
            path = match
        actual = report.document_articles.get(path)
        minimum = int(requirement.get("min_articles", 1))
        if actual is None:
            failures.append(f"required act missing: {requirement['codice_redazionale']}")
        elif actual < minimum:
            failures.append(f"{path} has {actual} articles, expected at least {minimum}")
        required_anchors = requirement.get("required_anchors", [])
        if not required_anchors:
            continue
        if snapshot is None:
            anchors = set(report.document_anchors.get(path, []))
        else:
            markdown = snapshot / path
            anchors = (
                set(re.findall(r'<a id="([^"]+)"', markdown.read_text(encoding="utf-8")))
                if markdown.is_file() else set()
            )
        for anchor in required_anchors:
            if anchor not in anchors:
                failures.append(f"{path} is missing required anchor {anchor}")
    if failures:
        raise QualityGateError("coverage gate failed:\n- " + "\n- ".join(failures))
    return [gap["description"] for gap in config.get("known_gaps", [])]


def write_indexes(output: Path, candidates: list[Candidate], report: ConversionReport,
                  collections_requested: int, collections_downloaded: int,
                  known_gaps: list[str] | None = None,
                  memberships: dict[str, set[str]] | None = None,
                  fallbacks: list[dict] | None = None,
                  carried_index: dict[str, dict[str, str]] | None = None,
                  previous: dict | None = None,
                  source_editions: dict[str, str] | None = None) -> dict:
    memberships = memberships or {}

    (output / "SOURCE_CONDITIONS.md").write_bytes(SOURCE_CONDITIONS_BYTES)
    carried_index = carried_index or {}
    type_counts: Counter[str] = Counter()
    year_counts: Counter[str] = Counter()
    urn_index: dict[str, dict[str, str]] = {}
    code_index: dict[str, list[dict[str, str]]] = {}
    for candidate in candidates:
        urn = candidate.metadata.urn or ""
        memberships.setdefault(candidate.collection, set()).add(urn)
        type_counts[candidate.metadata.tipo or "ignoto"] += 1
        year = candidate.metadata.data
        year_counts[year[:4] if year and year != "null" else "ignoto"] += 1
        urn_index[urn] = {
            "path": candidate.repo_path,
            "codice_redazionale": candidate.metadata.codice_redazionale or "",
        }
        code_index.setdefault(candidate.metadata.codice_redazionale or "", []).append({
            "path": candidate.repo_path,
            "urn": urn,
        })
    # gli atti carried (collezioni in fallback) sono cittadini di primo livello dell'indice:
    # senza questo merge sparirebbero dall'urn-index e il run successivo non li porterebbe mai piu'
    from .frontmatter import read_frontmatter
    for urn, entry in carried_index.items():
        if urn in urn_index:
            continue
        metadata = read_frontmatter(output / entry["path"])
        type_counts[metadata.get("tipo") or "ignoto"] += 1
        year = metadata.get("data")
        year_counts[year[:4] if year and year != "null" else "ignoto"] += 1
        codice = re.sub(r"-[0-9a-f]{12}$", "", Path(entry["path"]).stem)
        urn_index.setdefault(urn, {"path": entry["path"], "codice_redazionale": codice})
        code_index.setdefault(codice, []).append({"path": entry["path"], "urn": urn})
    collections_dir = output / "collections"
    collections_dir.mkdir(exist_ok=True)
    for name, urns in sorted(memberships.items()):
        slug = "-".join(name.casefold().split())
        (collections_dir / f"{slug}.json").write_text(
            json.dumps({"schema_version": SCHEMA_VERSION, "name": name, "urns": sorted(urns & urn_index.keys())},
                       ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
        )
    (output / "urn-index.json").write_text(
        json.dumps({"schema_version": SCHEMA_VERSION, "documents": urn_index,
                    "by_codice_redazionale": code_index},
                   ensure_ascii=False, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    manifest = {
        "schema_version": SCHEMA_VERSION,
        "generated_at": datetime.now(timezone.utc).replace(microsecond=0).isoformat(),
        "coverage_date": date.today().isoformat(),
        "source_format": "AKN",
        "data_schema_version": 5,
        "source_conditions": "SOURCE_CONDITIONS.md",
        "collections": {"requested": collections_requested, "downloaded": collections_downloaded},
        "fallbacks": fallbacks or [],
        "counts": {
            "xml_received": report.xml_received, "acts": report.converted,
            "articles": report.articles, "skipped": report.skipped,
            "duplicates": report.duplicates, "internal_links": report.internal_links,
            "external_links": report.external_links,
            "unresolved_links": report.unresolved_links,
        },
        "by_type": dict(sorted(type_counts.items())),
        "by_year": dict(sorted(year_counts.items())),
        "by_collection": dict(sorted(report.collections.items())),
        "errors": [vars(error) for error in report.errors],
        "unsupported_tags": sorted(report.unsupported_tags),
        "known_gaps": known_gaps or [],
        "files": dict(sorted(report.hashes.items())),
        "document_articles": dict(sorted(report.document_articles.items())),
    }
    now = manifest["generated_at"]
    frozen = {row["collection"] for row in fallbacks or [] if not row.get("urn")}
    previous_status = (previous or {}).get("collection_status", {})
    manifest["collection_status"] = {
        name: {
            "checked_at": now,
            "last_successful_refresh": previous_status.get(name, {}).get("last_successful_refresh")
            if name in frozen else now,
            "edition_label": (source_editions or {}).get(name),
            "status": "preserved" if name in frozen else "refreshed",
            "preserved_documents": sum(row.get("collection") == name and bool(row.get("urn"))
                                       for row in fallbacks or []),
        } for name in sorted(report.collections)
    }
    manifest["freshness_note"] = (
        "coverage_date identifies the snapshot, not the validity or freshness of every act. "
        "An upstream edition label is not a content fingerprint. Unknown previous refreshes are null."
    )
    (output / "manifest.json").write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    return manifest


def write_delta(previous: dict | None, current: dict, output: Path) -> Path:
    before = (previous or {}).get("files", {})
    after = current.get("files", {})
    delta = {
        "schema_version": SCHEMA_VERSION,
        "from": (previous or {}).get("coverage_date"),
        "to": current.get("coverage_date"),
        "added": [{"path": p, "sha256": after[p]} for p in sorted(after.keys() - before.keys())],
        "removed": [{"path": p, "sha256": before[p]} for p in sorted(before.keys() - after.keys())],
        "modified": [
            {"path": p, "before": before[p], "after": after[p]}
            for p in sorted(before.keys() & after.keys()) if before[p] != after[p]
        ],
    }
    path = output / "delta.json"
    path.write_text(json.dumps(delta, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return path


_SNAPSHOT_INDEX_SQL = """
    CREATE INDEX documents_publication
        ON documents(fonte, data_pubblicazione, codice_redazionale, urn)
        WHERE data_pubblicazione IS NOT NULL;
    CREATE INDEX articles_start ON articles(valid_from) WHERE valid_from IS NOT NULL;
    CREATE INDEX documents_filters ON documents(tipo, data, stato_atto, valid_from, valid_to);
    CREATE INDEX articles_validity ON articles(document_urn, valid_from, valid_to);
"""
_FTS_SHADOW_SUFFIXES = ("data", "idx", "docsize", "config")


@contextmanager
def _snapshot_database(
    destination: Path, *, external_articles_fts: bool = False,
) -> Iterator[sqlite3.Connection]:
    # The batch writer hands the connection to one thread at a time.
    with closing(sqlite3.connect(destination, check_same_thread=False)) as connection:
        articles_fts_opts = "" if external_articles_fts else """
            INSERT INTO articles_fts(articles_fts, rank) VALUES('automerge', 0);
            INSERT INTO articles_fts(articles_fts, rank) VALUES('pgsz', 16384);
        """
        connection.executescript(f"""
            PRAGMA page_size=8192;
            PRAGMA journal_mode=OFF;
            PRAGMA synchronous=OFF;
            PRAGMA temp_store=MEMORY;
            PRAGMA cache_size=-262144;
            PRAGMA locking_mode=EXCLUSIVE;
            PRAGMA user_version=1;
            CREATE TABLE documents (
              urn TEXT PRIMARY KEY, codice_redazionale TEXT NOT NULL,
              tipo TEXT, data TEXT, titolo TEXT, stato_atto TEXT,
              valid_from TEXT, valid_to TEXT, path TEXT NOT NULL, text TEXT NOT NULL,
              data_pubblicazione TEXT, fonte TEXT
            );
            CREATE VIRTUAL TABLE documents_fts USING fts5(
                urn UNINDEXED, titolo, text, content='documents'
            );
            CREATE TABLE articles (
              document_urn TEXT NOT NULL REFERENCES documents(urn), anchor TEXT NOT NULL,
              version INTEGER NOT NULL, valid_from TEXT, valid_to TEXT, text TEXT NOT NULL,
              PRIMARY KEY (document_urn, anchor, version)
            );
            CREATE VIRTUAL TABLE articles_fts USING fts5(
                document_urn UNINDEXED, anchor UNINDEXED, version UNINDEXED, text, content='articles'
            );
            -- Bulk build: larger FTS5 pages and crisis-only merges cut build time and query I/O.
            INSERT INTO documents_fts(documents_fts, rank) VALUES('automerge', 0);
            INSERT INTO documents_fts(documents_fts, rank) VALUES('pgsz', 16384);
            {articles_fts_opts}
        """)
        connection.execute("BEGIN")
        try:
            yield connection
        except BaseException:
            if connection.in_transaction:
                connection.rollback()
            raise
        if connection.in_transaction:
            connection.commit()
        with connection:
            connection.executescript(_SNAPSHOT_INDEX_SQL)
        connection.execute("PRAGMA locking_mode=NORMAL")
        connection.execute("PRAGMA synchronous=FULL")
        connection.execute("PRAGMA journal_mode=DELETE")


def _extract_article_rows(
    urn: str | None,
    body: str,
    *,
    article_validity: dict[tuple[str, str], tuple[str | None, str | None]] | None = None,
    fallback_valid_from: str | None = None,
) -> list[tuple]:
    if 'data-akn-name="article"' not in body:
        return []
    from .dataset import ARTICLE

    matches = list(ARTICLE.finditer(body))
    if not matches:
        return []
    versions: dict[str, int] = {}
    art_rows: list[tuple] = []
    last = len(matches) - 1
    body_len = len(body)
    for index, match in enumerate(matches):
        end = matches[index + 1].start() if index < last else body_len
        anchor = match[1]
        version = versions.get(anchor, 0) + 1
        versions[anchor] = version
        valid_from = match[2]
        valid_to = match[3]
        if valid_from is None and urn and article_validity:
            derived = article_validity.get((urn, anchor))
            if derived is not None:
                valid_from, valid_to = derived[0], valid_to or derived[1]
        if valid_from is None and fallback_valid_from:
            valid_from = fallback_valid_from
        art_rows.append((urn, anchor, version, valid_from, valid_to, body[match.end():end].strip()))
    return art_rows


def load_history_article_validity(
    history_db: Path,
) -> dict[tuple[str, str], tuple[str | None, str | None]]:
    """Derive per-(urn, anchor) latest-version valid_from dates from history.sqlite."""
    if not history_db.is_file():
        return {}
    with closing(sqlite3.connect(history_db.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        return _history_article_validity(db)


def _history_article_validity(
    db: sqlite3.Connection, urn_filter: str | None = None,
) -> dict[tuple[str, str], tuple[str | None, str | None]]:
    from .akn import _iso_date
    from .dataset import ARTICLE
    from .history import decompress_markdown_blob, has_markdown_blobs_table

    result: dict[tuple[str, str], tuple[str | None, str | None]] = {}
    # Sort only rowids before reading compressed blobs. Sorting the joined rows
    # spills gigabytes to temporary files for frequently amended acts.
    ordered = """
        SELECT rowid AS id, urn, day FROM versions
        WHERE (archive LIKE '%-M' OR archive LIKE '%-O')
    """
    if urn_filter is not None:
        ordered += " AND urn = ?"
    ordered += " ORDER BY urn, day, rowid LIMIT -1"
    column = "v.markdown"
    join = ""
    if has_markdown_blobs_table(db):
        column = "COALESCE(v.markdown, b.data)"
        join = "LEFT JOIN markdown_blobs b ON b.sha256 = v.markdown_sha256"
    sql = f"""
        SELECT ordered.urn, ordered.day, {column}
        FROM ({ordered}) AS ordered CROSS JOIN versions v ON v.rowid = ordered.id
        {join}
    """
    current_urn: str | None = None
    # anchor -> (last_text_hash, first_day_with_this_hash)
    state: dict[str, tuple[str, str]] = {}

    def flush_urn(urn_key: str) -> None:
        for anchor, (_, since_day) in state.items():
            if iso := _iso_date(since_day[:10]):
                result[(urn_key, anchor)] = (iso, None)

    for urn, day, blob in db.execute(sql, () if urn_filter is None else (urn_filter,)):
        if blob is None or not urn or not day:
            continue
        if urn != current_urn:
            if current_urn is not None:
                flush_urn(current_urn)
            current_urn = urn
            state.clear()
        raw = decompress_markdown_blob(blob).decode("utf-8", errors="replace")
        body = raw.partition("\n---\n")[2]
        if 'data-akn-name="article"' not in body:
            continue
        matches = list(ARTICLE.finditer(body))
        last_idx = len(matches) - 1
        body_len = len(body)
        for idx, m in enumerate(matches):
            anchor = m[1]
            end = matches[idx + 1].start() if idx < last_idx else body_len
            art_hash = hashlib.sha256(body[m.end():end].strip().encode("utf-8")).hexdigest()
            prev = state.get(anchor)
            if prev is None or prev[0] != art_hash:
                state[anchor] = (art_hash, day)
    if current_urn is not None:
        flush_urn(current_urn)
    return result


class _SqliteBatchWriter:
    """Batch inserts with explicit rowids and optional dual-connection parallel FTS5 indexing."""

    def __init__(
        self,
        connection: sqlite3.Connection,
        *,
        doc_batch: int = 500,
        art_batch: int = 10_000,
        executor: ThreadPoolExecutor | None = None,
        aux_connection: sqlite3.Connection | None = None,
        aux_executor: ThreadPoolExecutor | None = None,
    ) -> None:
        self._executor = executor
        self._aux_connection = aux_connection
        self._aux_executor = aux_executor
        self._pending: Future[None] | None = None
        self._aux_pending: Future[None] | None = None
        self._connection = connection
        self._doc_batch = doc_batch
        self._art_batch = art_batch
        self._doc_rowid: int = connection.execute("SELECT COALESCE(MAX(rowid), 0) FROM documents").fetchone()[0]
        self._art_rowid: int = connection.execute("SELECT COALESCE(MAX(rowid), 0) FROM articles").fetchone()[0]
        self._documents: list[tuple] = []
        self._articles: list[tuple] = []
        self.main_write_seconds = 0.0
        self.aux_write_seconds = 0.0

    def add_document(
        self,
        urn: str | None,
        codice_redazionale: str | None,
        tipo: str | None,
        doc_date: str | None,
        titolo: str | None,
        stato_atto: str | None,
        valid_from: str | None,
        valid_to: str | None,
        relative: str,
        body: str,
        publication_date: str | None,
        fonte: str | None,
    ) -> None:
        self._documents.append((
            urn, codice_redazionale, tipo, doc_date, titolo, stato_atto,
            valid_from, valid_to, relative, body, publication_date, fonte,
        ))
        art_rows = _extract_article_rows(urn, body)
        if art_rows:
            self._articles.extend(art_rows)
        if len(self._documents) >= self._doc_batch or len(self._articles) >= self._art_batch:
            self._submit_batch()

    def add_record(self, relative: str, document: dict) -> None:
        self.add_document(
            document.get("urn"),
            document.get("codice_redazionale"),
            document.get("tipo"),
            document.get("data"),
            document.get("titolo"),
            document.get("stato_atto"),
            document.get("entrata_in_vigore"),
            document.get("abrogazione_data"),
            relative,
            document["text"],
            document.get("data_pubblicazione"),
            document.get("fonte"),
        )

    def add_raw(self, relative: str, raw: str, body: str) -> None:
        from .frontmatter import parse_frontmatter

        metadata = parse_frontmatter(raw, relative)
        ev = metadata.get("entrata_in_vigore")
        ab = metadata.get("abrogazione_data")
        dp = metadata.get("data_pubblicazione")

        self.add_document(
            metadata.get("urn"),
            metadata.get("codice_redazionale"),
            metadata.get("tipo"),
            metadata.get("data"),
            metadata.get("titolo"),
            metadata.get("stato_atto"),
            None if ev == "null" else ev,
            None if ab == "null" else ab,
            relative,
            body,
            None if dp == "null" else dp,
            metadata.get("fonte") or "Normattiva",
        )

    def add_prebuilt(self, doc_row: tuple, art_rows: list[tuple]) -> None:
        self._documents.append(doc_row)
        if art_rows:
            self._articles.extend(art_rows)
        if len(self._documents) >= self._doc_batch or len(self._articles) >= self._art_batch:
            self._submit_batch()

    def add_prebuilt_batch(self, doc_rows: list[tuple], art_rows: list[tuple]) -> None:
        self._documents.extend(doc_rows)
        if art_rows:
            self._articles.extend(art_rows)
        if len(self._documents) >= self._doc_batch or len(self._articles) >= self._art_batch:
            self._submit_batch()

    def _prepare_rows(
        self, documents: list[tuple], articles: list[tuple],
    ) -> tuple[list[tuple], list[tuple], list[tuple], list[tuple]]:
        doc_start = self._doc_rowid + 1
        art_start = self._art_rowid + 1
        self._doc_rowid += len(documents)
        self._art_rowid += len(articles)
        doc_rows = [(doc_start + i, *row) for i, row in enumerate(documents)]
        dfts_rows = [(doc_start + i, row[4], row[9]) for i, row in enumerate(documents)]
        art_rows = [(art_start + i, *row) for i, row in enumerate(articles)]
        afts_rows = [(art_start + i, row[5]) for i, row in enumerate(articles)]
        return doc_rows, dfts_rows, art_rows, afts_rows

    def _wait_pending(self) -> None:
        if self._pending is not None:
            pending, self._pending = self._pending, None
            pending.result()
        if self._aux_pending is not None:
            aux_pending, self._aux_pending = self._aux_pending, None
            aux_pending.result()

    def flush(self) -> None:
        self._wait_pending()
        if self._documents or self._articles:
            doc_rows, dfts_rows, art_rows, afts_rows = self._prepare_rows(
                self._documents, self._articles,
            )
            self._documents.clear()
            self._articles.clear()
            if self._aux_connection is not None:
                self._write_main(doc_rows, dfts_rows, art_rows, None)
                self._write_aux(afts_rows)
            else:
                self._write_main(doc_rows, dfts_rows, art_rows, afts_rows)

    def _submit_batch(self) -> None:
        if self._executor is None:
            self.flush()
            return
        doc_rows, dfts_rows, art_rows, afts_rows = self._prepare_rows(
            self._documents, self._articles,
        )
        self._documents, self._articles = [], []
        # Keep only one batch in flight per connection. Propagate errors before queuing more.
        if self._pending is not None:
            pending, self._pending = self._pending, None
            pending.result()
        if self._aux_connection is not None and self._aux_executor is not None:
            self._pending = self._executor.submit(
                self._write_main, doc_rows, dfts_rows, art_rows, None,
            )
            if self._aux_pending is not None:
                aux_pending, self._aux_pending = self._aux_pending, None
                aux_pending.result()
            self._aux_pending = self._aux_executor.submit(self._write_aux, afts_rows)
        else:
            self._pending = self._executor.submit(
                self._write_main, doc_rows, dfts_rows, art_rows, afts_rows,
            )

    def _write_main(
        self,
        doc_rows: list[tuple],
        dfts_rows: list[tuple],
        art_rows: list[tuple],
        afts_rows: list[tuple] | None,
    ) -> None:
        started = time.perf_counter()
        if doc_rows:
            self._connection.executemany(
                "INSERT INTO documents(rowid,urn,codice_redazionale,tipo,data,titolo,stato_atto,"
                "valid_from,valid_to,path,text,data_pubblicazione,fonte) "
                "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                doc_rows,
            )
            self._connection.executemany(
                "INSERT INTO documents_fts(rowid, titolo, text) VALUES (?,?,?)",
                dfts_rows,
            )
        if art_rows:
            self._connection.executemany(
                "INSERT INTO articles(rowid,document_urn,anchor,version,valid_from,valid_to,text) "
                "VALUES (?,?,?,?,?,?,?)",
                art_rows,
            )
            if afts_rows:
                self._connection.executemany(
                    "INSERT INTO articles_fts(rowid, text) VALUES (?,?)",
                    afts_rows,
                )
        self.main_write_seconds += time.perf_counter() - started

    def _write_aux(self, afts_rows: list[tuple]) -> None:
        if afts_rows and self._aux_connection is not None:
            started = time.perf_counter()
            self._aux_connection.executemany(
                "INSERT INTO articles_fts(rowid, text) VALUES (?,?)",
                afts_rows,
            )
            self.aux_write_seconds += time.perf_counter() - started


def _open_articles_fts_aux(path: Path) -> sqlite3.Connection:
    path.unlink(missing_ok=True)
    connection = sqlite3.connect(path, check_same_thread=False)
    connection.executescript("""
        PRAGMA page_size=8192;
        PRAGMA journal_mode=OFF;
        PRAGMA synchronous=OFF;
        PRAGMA temp_store=MEMORY;
        PRAGMA cache_size=-131072;
        PRAGMA locking_mode=EXCLUSIVE;
        CREATE TABLE articles (
          document_urn TEXT NOT NULL, anchor TEXT NOT NULL,
          version INTEGER NOT NULL, valid_from TEXT, valid_to TEXT, text TEXT NOT NULL
        );
        CREATE VIRTUAL TABLE articles_fts USING fts5(
            document_urn UNINDEXED, anchor UNINDEXED, version UNINDEXED, text, content='articles'
        );
        INSERT INTO articles_fts(articles_fts, rank) VALUES('automerge', 0);
        INSERT INTO articles_fts(articles_fts, rank) VALUES('pgsz', 16384);
    """)
    connection.execute("BEGIN")
    return connection


@contextmanager
def _snapshot_writer(destination: Path) -> Iterator[_SqliteBatchWriter]:
    aux_path = destination.with_name(f".{destination.name}.{os.getpid()}.{id(destination)}.fts.tmp")
    aux_conn: sqlite3.Connection | None = None
    try:
        aux_conn = _open_articles_fts_aux(aux_path)
        with (
            _snapshot_database(destination, external_articles_fts=True) as db,
            ThreadPoolExecutor(max_workers=1) as main_executor,
            ThreadPoolExecutor(max_workers=1) as aux_executor,
        ):
            writer = _SqliteBatchWriter(
                db,
                executor=main_executor,
                aux_connection=aux_conn,
                aux_executor=aux_executor,
            )
            try:
                yield writer
                writer.flush()
            except BaseException:
                # Ensure background SQLite work finishes before tearing down connections.
                try:
                    writer._wait_pending()
                except BaseException:
                    pass
                raise
            if aux_conn.in_transaction:
                aux_conn.commit()
            aux_conn.close()
            aux_conn = None
            if db.in_transaction:
                db.commit()
            merge_started = time.perf_counter()
            db.execute("ATTACH DATABASE ? AS aux_fts", (str(aux_path),))
            try:
                with db:
                    for suffix in _FTS_SHADOW_SUFFIXES:
                        db.execute(f"DELETE FROM main.articles_fts_{suffix}")
                        db.execute(
                            f"INSERT INTO main.articles_fts_{suffix} "
                            f"SELECT * FROM aux_fts.articles_fts_{suffix}"
                        )
            except sqlite3.OperationalError:
                with db:
                    db.execute("INSERT INTO articles_fts(articles_fts, rank) VALUES('automerge', 0)")
                    db.execute("INSERT INTO articles_fts(articles_fts, rank) VALUES('pgsz', 16384)")
                    db.execute("INSERT INTO articles_fts(articles_fts) VALUES('rebuild')")
            finally:
                db.execute("DETACH DATABASE aux_fts")
            logger.info(
                "SQLite FTS5 timings target=%s main_write=%.2fs aux_write=%.2fs aux_merge=%.2fs",
                destination.name,
                writer.main_write_seconds,
                writer.aux_write_seconds,
                time.perf_counter() - merge_started,
            )
    finally:
        if aux_conn is not None:
            aux_conn.close()
        aux_path.unlink(missing_ok=True)


def _write_sqlite_document(
    connection: sqlite3.Connection, relative: str, raw: str, body: str,
) -> None:
    writer = _SqliteBatchWriter(connection, doc_batch=1, art_batch=1)
    writer.add_raw(relative, raw, body)
    writer.flush()


def _parse_sqlite_md_batch(
    atti_prefix: str,
    names: list[str],
    article_validity: dict[tuple[str, str], tuple[str | None, str | None]] | None = None,
) -> tuple[list[tuple], list[tuple]]:
    from .dataset import fallback_valid_from
    from .frontmatter import parse_frontmatter

    docs: list[tuple] = []
    arts: list[tuple] = []
    for name in names:
        with open(atti_prefix + name, "rb") as stream:
            raw = stream.read().decode("utf-8")
        if "\r" in raw:
            raw = raw.replace("\r\n", "\n").replace("\r", "\n")
        relative = "atti/" + name
        metadata = parse_frontmatter(raw, relative)
        sep = raw.find("\n---\n")
        body = (raw[sep + 5:] if sep != -1 else raw).strip()
        urn = metadata.get("urn")
        ev = metadata.get("entrata_in_vigore")
        ab = metadata.get("abrogazione_data")
        dp = metadata.get("data_pubblicazione")
        ev_clean = None if ev == "null" else ev
        fallback_vf = fallback_valid_from(metadata)
        docs.append((
            urn,
            metadata.get("codice_redazionale"),
            metadata.get("tipo"),
            metadata.get("data"),
            metadata.get("titolo"),
            metadata.get("stato_atto"),
            ev_clean,
            None if ab == "null" else ab,
            relative,
            body,
            None if dp == "null" else dp,
            metadata.get("fonte") or "Normattiva",
        ))
        art_rows = _extract_article_rows(
            urn, body, article_validity=article_validity, fallback_valid_from=fallback_vf,
        )
        if art_rows:
            arts.extend(art_rows)
    return docs, arts


def build_sqlite(
    snapshot: Path, destination: Path, *, history_db: Path | None = None,
) -> None:
    atti = snapshot / "atti"
    names = sorted(entry.name for entry in os.scandir(atti) if entry.name.endswith(".md"))
    atti_prefix = f"{atti}{os.sep}"
    article_validity = load_history_article_validity(history_db) if history_db else None
    with _snapshot_writer(destination) as writer:
        if len(names) < 256:
            docs, arts = _parse_sqlite_md_batch(atti_prefix, names, article_validity)
            writer.add_prebuilt_batch(docs, arts)
            return
        batch_size = 500
        chunks = [names[i:i + batch_size] for i in range(0, len(names), batch_size)]
        reader_workers = min(2, max(1, os.cpu_count() or 1))
        max_in_flight = reader_workers * 2
        with ThreadPoolExecutor(max_workers=reader_workers) as reader_pool:
            pending: deque[Future[tuple[list[tuple], list[tuple]]]] = deque()
            chunk_iter = iter(chunks)
            try:
                for _ in range(max_in_flight):
                    chunk = next(chunk_iter, None)
                    if chunk is None:
                        break
                    pending.append(
                        reader_pool.submit(_parse_sqlite_md_batch, atti_prefix, chunk, article_validity)
                    )
                while pending:
                    future = pending.popleft()
                    chunk = next(chunk_iter, None)
                    if chunk is not None:
                        pending.append(
                            reader_pool.submit(
                                _parse_sqlite_md_batch, atti_prefix, chunk, article_validity
                            )
                        )
                    docs, arts = future.result()
                    writer.add_prebuilt_batch(docs, arts)
            except BaseException:
                for future in pending:
                    future.cancel()
                raise


def _add_tar_file(archive: tarfile.TarFile, path: Path, root: Path, stream: BinaryIO) -> None:
    info = archive.gettarinfo(str(path), path.relative_to(root).as_posix())
    info.mtime = 0
    info.uid = info.gid = 0
    info.uname = info.gname = ""
    archive.addfile(info, stream)


class _HashingWriter:
    """File-like binary sink that computes SHA-256 on the fly without re-reading output."""

    def __init__(self, stream: BinaryIO) -> None:
        self._stream = stream
        self._hasher = hashlib.sha256()

    def write(self, data: bytes | bytearray | memoryview) -> int:
        self._hasher.update(data)
        return self._stream.write(data)

    def flush(self) -> None:
        self._stream.flush()

    def close(self) -> None:
        self._stream.close()

    def hexdigest(self) -> str:
        return self._hasher.hexdigest()

    def __enter__(self) -> _HashingWriter:
        return self

    def __exit__(self, *args) -> None:
        self.close()


@contextmanager
def _record_writer(
    jsonl: BinaryIO, destination: Path, fields: tuple[str, ...], *, sort_keys: bool = False,
) -> Iterator[Callable[[dict], None]]:
    import pyarrow
    import pyarrow.parquet as parquet

    from .dataset import parquet_schema

    schema = parquet_schema(fields)
    columns: dict[str, list] = {name: [] for name in fields}
    jsonl_buffer: list[str] = []
    row_count = 0
    batch_bytes = 0
    row_limit = 8_192
    byte_limit = 32 * 1024 * 1024
    with parquet.ParquetWriter(destination, schema, compression="zstd") as writer:
        def flush() -> None:
            nonlocal row_count, batch_bytes
            if row_count:
                jsonl.write("".join(jsonl_buffer).encode("utf-8"))
                jsonl_buffer.clear()
                writer.write_table(pyarrow.Table.from_pydict(columns, schema=schema))
                for values in columns.values():
                    values.clear()
                row_count = 0
                batch_bytes = 0

        def append(record: dict) -> None:
            nonlocal row_count, batch_bytes
            encoded = json.dumps(record, ensure_ascii=False, sort_keys=sort_keys) + "\n"
            encoded_len = len(encoded)
            if batch_bytes + encoded_len > byte_limit and row_count:
                flush()
            jsonl_buffer.append(encoded)
            for name in fields:
                columns[name].append(record.get(name))
            row_count += 1
            batch_bytes += encoded_len
            if row_count >= row_limit or batch_bytes >= byte_limit:
                flush()

        yield append
        flush()


def _archive_documents(
    snapshot: Path,
    archive: tarfile.TarFile,
    sqlite: _SqliteBatchWriter,
    *,
    deadline_monotonic: float | None = None,
) -> Iterator[tuple[dict, bool]]:
    """Share each Markdown read between the archive, database and record exports."""
    from .dataset import document_record, load_json

    manifest = load_json(snapshot / "manifest.json", {})
    memberships: dict[str, list[str]] = {}
    for path in sorted((snapshot / "collections").glob("*.json")):
        collection = load_json(path)
        for urn in collection["urns"]:
            memberships.setdefault(urn, []).append(collection["name"])
    fallbacks = manifest.get("fallbacks", [])
    preserved = {row["urn"]: row.get("reason") for row in fallbacks if row.get("urn")}
    frozen = {row["collection"] for row in fallbacks if not row.get("urn")}
    aliases_path = snapshot / "source-aliases.json"
    has_aliases = aliases_path.is_file()
    aliases = load_json(aliases_path, {})
    provenance = load_json(snapshot / "gazzetta-provenance.json", {}).get("acts", {})
    text_complete = {row["urn"]: row.get("text_complete") for row in provenance.values()}
    seen: dict[str, str] = {}

    for index, path in enumerate(sorted(snapshot.rglob("*"))):
        if deadline_monotonic is not None and index % 500 == 0 and time.monotonic() >= deadline_monotonic:
            raise SnapshotDeadlineReached("artifacts")
        if not path.is_file():
            continue
        relative = path.relative_to(snapshot)
        canonical = relative.parent == Path("atti") and path.suffix == ".md"
        original = relative.parts[0] == "originals" and path.suffix == ".md"
        with path.open("rb") as stream:
            if not (canonical or original):
                _add_tar_file(archive, path, snapshot, stream)
                continue
            content = stream.read()
        _add_tar_file(archive, path, snapshot, io.BytesIO(content))
        raw = content.decode("utf-8")
        if "\r" in raw:
            raw = raw.replace("\r\n", "\n").replace("\r", "\n")
        rel_posix = relative.as_posix()
        document = document_record(rel_posix, raw)
        if canonical:
            sqlite.add_record(rel_posix, document)
        urn = document["urn"]
        body_hash = hashlib.sha256(document["text"].encode()).hexdigest()
        if urn in seen:
            if body_hash != seen[urn]:
                raise ValueError(f"conflicting representations for the same document identity: {urn}")
            continue
        seen[urn] = body_hash
        collections = memberships.get(urn, [])
        reason = preserved.get(urn)
        collection_fallback = urn not in preserved and not frozen.isdisjoint(collections)
        covered: bool | None = (
            True if document["fonte"] == "Normattiva"
            else (urn in aliases if has_aliases and original else None)
        )
        yield document | {
            "canonical_urn": aliases.get(urn, urn),
            "covered_by_normattiva": covered,
            "text_complete": text_complete.get(urn),
            "collections": collections,
            "snapshot_date": manifest.get("coverage_date"),
            "preserved": urn in preserved or collection_fallback,
            "preservation_reason": "collection fallback" if collection_fallback else reason,
        }, canonical


def _add_tar_bytes(
    archive: tarfile.TarFile, rel_posix: str, st_mode: int, content: bytes
) -> None:
    info = tarfile.TarInfo(rel_posix)
    info.size = len(content)
    info.mode = stat.S_IMODE(st_mode)
    info.mtime = 0
    info.uid = info.gid = 0
    info.uname = info.gname = ""
    archive.addfile(info, io.BytesIO(content))


def _iter_sorted_snapshot_files(root: Path) -> Iterator[tuple[str, Path]]:
    """Yield (rel_posix, path) in exact sorted(root.rglob('*')) order using os.scandir."""
    def walk(directory: Path, prefix: str) -> Iterator[tuple[str, Path]]:
        with os.scandir(directory) as it:
            entries = sorted(it, key=lambda entry: entry.name)
        for entry in entries:
            rel = f"{prefix}{entry.name}" if prefix else entry.name
            if entry.is_dir(follow_symlinks=False):
                yield from walk(Path(entry.path), f"{rel}/")
            elif entry.is_file(follow_symlinks=True):
                yield rel, Path(entry.path)

    yield from walk(root, "")


_ARTIFACT_WORKER_STATE: dict[str, object] = {}


def _init_artifact_worker(
    snapshot_str: str,
    memberships: dict[str, list[str]],
    preserved: dict[str, str | None],
    frozen: set[str],
    aliases: dict[str, str],
    text_complete: dict[str, bool | None],
    coverage_date: str | None,
    has_aliases: bool,
    doc_fields: tuple[str, ...],
    chunk_fields: tuple[str, ...],
    history_db: Path | None,
) -> None:
    _ARTIFACT_WORKER_STATE.clear()
    _ARTIFACT_WORKER_STATE.update({
        "snapshot": Path(snapshot_str),
        "history_db": history_db,
        "memberships": memberships,
        "preserved": preserved,
        "frozen": frozen,
        "aliases": aliases,
        "text_complete": text_complete,
        "coverage_date": coverage_date,
        "has_aliases": has_aliases,
        "doc_fields": doc_fields,
        "chunk_fields": chunk_fields,
    })


_VARYING_CHUNK_FIELDS = (
    "anchor", "version", "valid_from", "valid_to", "kind",
    "id", "text", "part", "sha256", "temporal_known",
)


def _process_artifact_md_batch(
    items: list[tuple[str, bool, bool]],
) -> list[tuple]:
    history_db = cast(Path | None, _ARTIFACT_WORKER_STATE["history_db"])
    if history_db is None:
        return _artifact_rows(items, None)
    # Use versions_identity(urn, ...) and retain only one act per worker.
    with closing(sqlite3.connect(history_db.as_uri() + "?mode=ro", uri=True)) as db:
        return _artifact_rows(items, db)


def _artifact_rows(
    items: list[tuple[str, bool, bool]], history: sqlite3.Connection | None,
) -> list[tuple]:
    from .dataset import (
        article_records,
        DEFAULT_CHUNK_MAX_CHARS,
        _article_heading_prefix,
        _clean_article_text,
        _document_title,
        _pieces,
        document_record,
    )

    state = _ARTIFACT_WORKER_STATE
    snapshot = cast(Path, state["snapshot"])
    memberships = cast(dict[str, list[str]], state["memberships"])
    preserved = cast(dict[str, str | None], state["preserved"])
    frozen = cast(set[str], state["frozen"])
    aliases = cast(dict[str, str], state["aliases"])
    text_complete = cast(dict[str, bool | None], state["text_complete"])
    coverage_date = cast(str | None, state["coverage_date"])
    has_aliases = cast(bool, state["has_aliases"])
    doc_fields = cast(tuple[str, ...], state["doc_fields"])
    chunk_fields = cast(tuple[str, ...], state["chunk_fields"])
    const_chunk_fields = tuple(f for f in chunk_fields if f not in _VARYING_CHUNK_FIELDS)
    text_doc_idx = doc_fields.index("text")

    results: list[tuple] = []
    for rel_posix, canonical, original in items:
        path = snapshot / rel_posix
        st_mode = path.stat().st_mode
        with path.open("rb") as stream:
            content = stream.read()
        raw = content.decode("utf-8")
        if "\r" in raw:
            raw = raw.replace("\r\n", "\n").replace("\r", "\n")
        document = document_record(rel_posix, raw)
        urn = document["urn"]
        body = document["text"]
        body_hash = hashlib.sha256(body.encode("utf-8")).hexdigest()

        # Parse article spans once and share between SQLite and chunk exports.
        validity = _history_article_validity(history, urn) if history and canonical else None
        articles = list(article_records(document, article_validity=validity))

        sqlite_payload = None
        if canonical:
            doc_row = (
                urn,
                document.get("codice_redazionale"),
                document.get("tipo"),
                document.get("data"),
                document.get("titolo"),
                document.get("stato_atto"),
                document.get("entrata_in_vigore"),
                document.get("abrogazione_data"),
                rel_posix,
                body,
                document.get("data_pubblicazione"),
                document.get("fonte"),
            )
            art_rows = [
                (urn, a["anchor"], a["version"], a["valid_from"], a["valid_to"], a["text"])
                for a in articles if a["kind"] == "article"
            ]
            sqlite_payload = (doc_row, art_rows)

        collections = memberships.get(urn, [])
        reason = preserved.get(urn)
        collection_fallback = urn not in preserved and not frozen.isdisjoint(collections)
        covered: bool | None = (
            True if document["fonte"] == "Normattiva"
            else (urn in aliases if has_aliases and original else None)
        )
        enriched = document | {
            "canonical_urn": aliases.get(urn, urn),
            "covered_by_normattiva": covered,
            "text_complete": text_complete.get(urn),
            "collections": collections,
            "snapshot_date": coverage_date,
            "preserved": urn in preserved or collection_fallback,
            "preservation_reason": "collection fallback" if collection_fallback else reason,
        }

        doc_jsonl = b""
        doc_vals: list | None = None
        if canonical:
            doc_jsonl = (json.dumps(enriched, ensure_ascii=False, sort_keys=True) + "\n").encode("utf-8")
            doc_vals = [enriched.get(name) for name in doc_fields]
            # Avoid pickling the full document text twice; consumer fills from sqlite_payload.
            doc_vals[text_doc_idx] = None

        title = _document_title(enriched)
        source_sha256 = enriched.get("sha256")
        source_url = enriched.get("fonte_url")
        base_hash = hashlib.sha256((title + "\n").encode("utf-8"))

        # Preserve exact dict key order of dataset.chunk_records for identical JSONL bytes.
        chunk_row: dict[str, object] = {k: v for k, v in enriched.items() if k != "text"}
        chunk_row["anchor"] = None
        chunk_row["version"] = 0
        chunk_row["valid_from"] = None
        chunk_row["valid_to"] = None
        chunk_row["text"] = ""
        chunk_row["kind"] = ""
        chunk_row["id"] = ""
        chunk_row["document_urn"] = urn
        chunk_row["title"] = title
        chunk_row["part"] = 0
        chunk_row["source_sha256"] = source_sha256
        chunk_row["temporal_known"] = False
        chunk_row["source_url"] = source_url

        col_anchor: list = []
        col_version: list = []
        col_valid_from: list = []
        col_valid_to: list = []
        col_kind: list = []
        col_id: list = []
        col_text: list = []
        col_part: list = []
        col_sha256: list = []
        col_temporal: list = []
        chunks_jsonl_parts: list[str] = []

        for article in articles:
            anchor, version = article["anchor"], article["version"]
            valid_from, valid_to = article["valid_from"], article["valid_to"]
            raw_text, kind = article["text"], article["kind"]
            cleaned = _clean_article_text(raw_text)
            temporal_known = bool(valid_from)
            prefix = f"{urn}#{anchor}:{version}:"
            chunk_row["anchor"] = anchor
            chunk_row["version"] = version
            chunk_row["valid_from"] = valid_from
            chunk_row["valid_to"] = valid_to
            chunk_row["kind"] = kind
            chunk_row["temporal_known"] = temporal_known
            cont_prefix = _article_heading_prefix(cleaned, DEFAULT_CHUNK_MAX_CHARS)
            for number, piece in enumerate(
                _pieces(cleaned, DEFAULT_CHUNK_MAX_CHARS, continuation_prefix=cont_prefix)
            ):
                digest = base_hash.copy()
                digest.update(piece.encode("utf-8"))
                piece_sha = digest.hexdigest()
                piece_id = f"{prefix}{number}"
                chunk_row["id"] = piece_id
                chunk_row["text"] = piece
                chunk_row["part"] = number
                chunk_row["sha256"] = piece_sha
                chunks_jsonl_parts.append(json.dumps(chunk_row, ensure_ascii=False) + "\n")
                col_anchor.append(anchor)
                col_version.append(version)
                col_valid_from.append(valid_from)
                col_valid_to.append(valid_to)
                col_kind.append(kind)
                col_id.append(piece_id)
                col_text.append(piece)
                col_part.append(number)
                col_sha256.append(piece_sha)
                col_temporal.append(temporal_known)

        n_chunks = len(col_id)
        chunks_jsonl = "".join(chunks_jsonl_parts).encode("utf-8") if n_chunks else b""
        varying_cols = (
            col_anchor, col_version, col_valid_from, col_valid_to, col_kind,
            col_id, col_text, col_part, col_sha256, col_temporal,
        )
        const_vals = tuple(chunk_row.get(name) for name in const_chunk_fields) if n_chunks else ()
        results.append((
            rel_posix, st_mode, content, canonical, urn, body_hash,
            sqlite_payload, doc_jsonl, doc_vals, chunks_jsonl, varying_cols, const_vals, n_chunks,
        ))
    return results


def build_artifacts(
    snapshot: Path,
    artifacts: Path,
    *,
    history_db: Path | None = None,
    deadline_monotonic: float | None = None,
) -> list[Path]:
    """Build release files. zstandard and pyarrow are required distribution dependencies."""
    from .dataset import CHUNK_FIELDS, DOCUMENT_FIELDS, load_json, parquet_schema

    if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
        raise SnapshotDeadlineReached("artifacts")
    artifacts_started = time.perf_counter()
    scan_seconds = 0.0
    worker_wait_seconds = 0.0
    tar_seconds = 0.0
    jsonl_seconds = 0.0
    sqlite_submit_seconds = 0.0
    sqlite_finalize_seconds = 0.0
    doc_pq_seconds = 0.0
    chunk_pq_seconds = 0.0
    artifacts.mkdir(parents=True, exist_ok=True)
    tar_path = artifacts / "markdown.tar.zst"
    jsonl_path = artifacts / "corpus.jsonl.zst"
    parquet_path = artifacts / "corpus.parquet"
    chunks_parquet = artifacts / "chunks.parquet"
    chunks_jsonl = artifacts / "chunks.jsonl.zst"
    sqlite_path = artifacts / "corpus.sqlite"

    manifest = load_json(snapshot / "manifest.json", {})
    memberships: dict[str, list[str]] = {}
    collections_dir = snapshot / "collections"
    if collections_dir.is_dir():
        for path in sorted(collections_dir.glob("*.json")):
            collection = load_json(path)
            for urn in collection["urns"]:
                memberships.setdefault(urn, []).append(collection["name"])
    fallbacks = manifest.get("fallbacks", [])
    preserved = {row["urn"]: row.get("reason") for row in fallbacks if row.get("urn")}
    frozen = {row["collection"] for row in fallbacks if not row.get("urn")}
    aliases_path = snapshot / "source-aliases.json"
    has_aliases = aliases_path.is_file()
    aliases = load_json(aliases_path, {})
    provenance = load_json(snapshot / "gazzetta-provenance.json", {}).get("acts", {})
    text_complete = {row["urn"]: row.get("text_complete") for row in provenance.values()}
    coverage_date = manifest.get("coverage_date")

    doc_fields = tuple(sorted(DOCUMENT_FIELDS))
    chunk_fields = DOCUMENT_FIELDS + CHUNK_FIELDS
    const_chunk_fields = tuple(f for f in chunk_fields if f not in _VARYING_CHUNK_FIELDS)
    text_doc_idx = doc_fields.index("text")

    # Group files in exact sorted order into non-md files and bounded md batches.
    scan_started = time.perf_counter()
    segments: list[tuple[str, object]] = []
    md_batch: list[tuple[str, bool, bool]] = []
    md_batch_size = 64
    md_file_count = 0
    for rel_posix, path in _iter_sorted_snapshot_files(snapshot):
        is_md = rel_posix.endswith(".md")
        canonical = is_md and rel_posix.startswith("atti/") and "/" not in rel_posix[5:]
        original = is_md and rel_posix.startswith("originals/")
        if canonical or original:
            md_batch.append((rel_posix, canonical, original))
            md_file_count += 1
            if len(md_batch) >= md_batch_size:
                segments.append(("md", md_batch))
                md_batch = []
        else:
            if md_batch:
                segments.append(("md", md_batch))
                md_batch = []
            segments.append(("other", path))
    if md_batch:
        segments.append(("md", md_batch))
    scan_seconds = time.perf_counter() - scan_started

    initargs = (
        str(snapshot), memberships, preserved, frozen, aliases,
        text_complete, coverage_date, has_aliases, doc_fields, chunk_fields,
        history_db.resolve() if history_db and history_db.is_file() else None,
    )
    workers = max(1, WORKER_PROCESSES)
    use_pool = workers > 1 and md_file_count >= 64

    # Start worker pool before creating Arrow/zstd/SQLite threads so fork COW stays available.
    with ExitStack() as pool_stack:
        pool: ProcessPoolExecutor | None = None
        if use_pool:
            mp_ctx = worker_mp_context(allow_fork=True)
            fork = mp_ctx.get_start_method() == "fork"
            if fork:
                _init_artifact_worker(*initargs)
                pool_stack.callback(_ARTIFACT_WORKER_STATE.clear)
                pool = pool_stack.enter_context(ProcessPoolExecutor(
                    max_workers=workers,
                    mp_context=mp_ctx,
                ))
            else:
                pool = pool_stack.enter_context(ProcessPoolExecutor(
                    max_workers=workers,
                    mp_context=mp_ctx,
                    initializer=_init_artifact_worker,
                    initargs=initargs,
                ))
        else:
            _init_artifact_worker(*initargs)
            pool_stack.callback(_ARTIFACT_WORKER_STATE.clear)

        import pyarrow
        import pyarrow.parquet as pq
        import zstandard

        pyarrow.set_cpu_count(WORKER_PROCESSES)
        doc_schema = parquet_schema(doc_fields)
        chunk_schema = parquet_schema(chunk_fields)

        def compress(sink: _HashingWriter):
            compressor = zstandard.ZstdCompressor(level=3, threads=WORKER_PROCESSES)
            return compressor.stream_writer(cast(BinaryIO, sink), closefd=False)

        with (
            _HashingWriter(tar_path.open("wb")) as tar_sink,
            _HashingWriter(jsonl_path.open("wb")) as jsonl_sink,
            _HashingWriter(chunks_jsonl.open("wb")) as chunk_sink,
        ):
            with (
                compress(tar_sink) as tar_stream,
                tarfile.open(fileobj=tar_stream, mode="w|") as archive,
                compress(jsonl_sink) as jsonl_stream,
                pq.ParquetWriter(parquet_path, doc_schema, compression="zstd") as doc_parquet,
                compress(chunk_sink) as chunk_stream,
                pq.ParquetWriter(chunks_parquet, chunk_schema, compression="zstd") as chunk_parquet_writer,
                _snapshot_writer(sqlite_path) as sqlite_writer,
                ThreadPoolExecutor(max_workers=1) as doc_pq_pool,
                ThreadPoolExecutor(max_workers=1) as chunk_pq_pool,
            ):
                doc_columns: dict[str, list] = {name: [] for name in doc_fields}
                chunk_columns: dict[str, list] = {name: [] for name in chunk_fields}
                doc_rows = doc_bytes = 0
                chunk_rows = chunk_bytes = 0
                row_limit = 8_192
                byte_limit = 32 * 1024 * 1024
                seen: dict[str, str] = {}
                doc_pq_pending: Future[None] | None = None
                chunk_pq_pending: Future[None] | None = None

                def write_doc_table(cols: dict[str, list]) -> None:
                    nonlocal doc_pq_seconds
                    started = time.perf_counter()
                    doc_parquet.write_table(pyarrow.Table.from_pydict(cols, schema=doc_schema))
                    doc_pq_seconds += time.perf_counter() - started

                def write_chunk_table(cols: dict[str, list]) -> None:
                    nonlocal chunk_pq_seconds
                    started = time.perf_counter()
                    chunk_parquet_writer.write_table(
                        pyarrow.Table.from_pydict(cols, schema=chunk_schema)
                    )
                    chunk_pq_seconds += time.perf_counter() - started

                def flush_docs(*, wait: bool = False) -> None:
                    nonlocal doc_columns, doc_rows, doc_bytes, doc_pq_pending
                    if doc_pq_pending is not None:
                        pending, doc_pq_pending = doc_pq_pending, None
                        pending.result()
                    if doc_rows:
                        batch_cols = doc_columns
                        doc_columns = {name: [] for name in doc_fields}
                        doc_rows = 0
                        doc_bytes = 0
                        if wait:
                            write_doc_table(batch_cols)
                        else:
                            doc_pq_pending = doc_pq_pool.submit(write_doc_table, batch_cols)

                def flush_chunks(*, wait: bool = False) -> None:
                    nonlocal chunk_columns, chunk_rows, chunk_bytes, chunk_pq_pending
                    if chunk_pq_pending is not None:
                        pending, chunk_pq_pending = chunk_pq_pending, None
                        pending.result()
                    if chunk_rows:
                        batch_cols = chunk_columns
                        chunk_columns = {name: [] for name in chunk_fields}
                        chunk_rows = 0
                        chunk_bytes = 0
                        if wait:
                            write_chunk_table(batch_cols)
                        else:
                            chunk_pq_pending = chunk_pq_pool.submit(write_chunk_table, batch_cols)

                def consume_md_results(results: list[tuple]) -> None:
                    nonlocal doc_rows, doc_bytes, chunk_rows, chunk_bytes
                    nonlocal tar_seconds, jsonl_seconds, sqlite_submit_seconds
                    for (
                        rel_posix, st_mode, content, canonical, urn, body_hash,
                        sqlite_payload, doc_jsonl, doc_vals, chunks_jsonl_b,
                        varying_cols, const_vals, n_chunks,
                    ) in results:
                        t0 = time.perf_counter()
                        _add_tar_bytes(archive, rel_posix, st_mode, content)
                        tar_seconds += time.perf_counter() - t0
                        if canonical and sqlite_payload is not None:
                            t0 = time.perf_counter()
                            sqlite_writer.add_prebuilt(*sqlite_payload)
                            sqlite_submit_seconds += time.perf_counter() - t0
                        if urn in seen:
                            if body_hash != seen[urn]:
                                raise ValueError(
                                    f"conflicting representations for the same document identity: {urn}"
                                )
                            continue
                        seen[urn] = body_hash
                        if canonical and doc_vals is not None:
                            if sqlite_payload is not None:
                                doc_vals[text_doc_idx] = sqlite_payload[0][9]
                            t0 = time.perf_counter()
                            jsonl_stream.write(doc_jsonl)
                            jsonl_seconds += time.perf_counter() - t0
                            if doc_rows and doc_bytes + len(doc_jsonl) > byte_limit:
                                flush_docs()
                            for name, val in zip(doc_fields, doc_vals, strict=True):
                                doc_columns[name].append(val)
                            doc_rows += 1
                            doc_bytes += len(doc_jsonl)
                            if doc_rows >= row_limit or doc_bytes >= byte_limit:
                                flush_docs()
                        if n_chunks:
                            t0 = time.perf_counter()
                            chunk_stream.write(chunks_jsonl_b)
                            jsonl_seconds += time.perf_counter() - t0
                            if chunk_rows and chunk_bytes + len(chunks_jsonl_b) > byte_limit:
                                flush_chunks()
                            for name, vals in zip(_VARYING_CHUNK_FIELDS, varying_cols, strict=True):
                                chunk_columns[name].extend(vals)
                            for name, val in zip(const_chunk_fields, const_vals, strict=True):
                                chunk_columns[name].extend([val] * n_chunks)
                            chunk_rows += n_chunks
                            chunk_bytes += len(chunks_jsonl_b)
                            if chunk_rows >= row_limit or chunk_bytes >= byte_limit:
                                flush_chunks()

                try:
                    if pool is not None:
                        max_in_flight = workers * 4
                        md_indices = [i for i, (kind, _) in enumerate(segments) if kind == "md"]
                        in_flight: deque[tuple[int, Future[list[tuple]]]] = deque()
                        next_md_pos = 0
                        try:
                            def refill() -> None:
                                nonlocal next_md_pos
                                while len(in_flight) < max_in_flight and next_md_pos < len(md_indices):
                                    seg_idx = md_indices[next_md_pos]
                                    batch = cast(list[tuple[str, bool, bool]], segments[seg_idx][1])
                                    in_flight.append((seg_idx, pool.submit(_process_artifact_md_batch, batch)))
                                    next_md_pos += 1

                            refill()
                            for seg_idx, (kind, payload) in enumerate(segments):
                                if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
                                    raise SnapshotDeadlineReached("artifacts")
                                if kind == "other":
                                    t0 = time.perf_counter()
                                    other_path = cast(Path, payload)
                                    with other_path.open("rb") as stream:
                                        _add_tar_file(archive, other_path, snapshot, stream)
                                    tar_seconds += time.perf_counter() - t0
                                else:
                                    expected_idx, future = in_flight.popleft()
                                    assert expected_idx == seg_idx
                                    refill()
                                    t0 = time.perf_counter()
                                    results = future.result()
                                    worker_wait_seconds += time.perf_counter() - t0
                                    consume_md_results(results)
                        except BaseException:
                            for _, future in in_flight:
                                future.cancel()
                            raise
                    else:
                        for kind, payload in segments:
                            if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
                                raise SnapshotDeadlineReached("artifacts")
                            if kind == "other":
                                t0 = time.perf_counter()
                                other_path = cast(Path, payload)
                                with other_path.open("rb") as stream:
                                    _add_tar_file(archive, other_path, snapshot, stream)
                                tar_seconds += time.perf_counter() - t0
                            else:
                                t0 = time.perf_counter()
                                results = _process_artifact_md_batch(cast(list[tuple[str, bool, bool]], payload))
                                worker_wait_seconds += time.perf_counter() - t0
                                consume_md_results(results)

                    flush_docs(wait=True)
                    flush_chunks(wait=True)
                    sqlite_finalize_started = time.perf_counter()
                except BaseException:
                    for pending in (doc_pq_pending, chunk_pq_pending):
                        if pending is not None:
                            try:
                                pending.result()
                            except BaseException:
                                pass
                    raise
            sqlite_finalize_seconds = time.perf_counter() - sqlite_finalize_started
            streamed_hashes = {
                tar_path: tar_sink.hexdigest(),
                jsonl_path: jsonl_sink.hexdigest(),
                chunks_jsonl: chunk_sink.hexdigest(),
            }
    hash_started = time.perf_counter()
    outputs = [tar_path, jsonl_path, parquet_path, chunks_parquet, chunks_jsonl, sqlite_path]
    for name in ("manifest.json", "urn-index.json", "delta.json", "SOURCE_CONDITIONS.md"):
        target = artifacts / name
        shutil.copy2(snapshot / name, target)
        outputs.append(target)
    unstreamed = [path for path in outputs if path not in streamed_hashes]
    if len(unstreamed) > 1:
        with ThreadPoolExecutor(max_workers=min(4, len(unstreamed))) as hash_pool:
            computed_hashes = dict(zip(unstreamed, hash_pool.map(sha256_file, unstreamed), strict=True))
    else:
        computed_hashes = {path: sha256_file(path) for path in unstreamed}
    sums = artifacts / "SHA256SUMS"
    sums.write_text("".join(
        f"{streamed_hashes.get(path) or computed_hashes[path]}  {path.name}\n" for path in outputs
    ), encoding="ascii")
    hash_seconds = time.perf_counter() - hash_started
    logger.info(
        "Artifacts timings total=%.2fs md_files=%d scan=%.2fs workers=%.2fs tar=%.2fs "
        "jsonl=%.2fs sqlite_submit=%.2fs sqlite_finalize=%.2fs parquet_docs=%.2fs "
        "parquet_chunks=%.2fs hash=%.2fs",
        time.perf_counter() - artifacts_started,
        md_file_count,
        scan_seconds,
        worker_wait_seconds,
        tar_seconds,
        jsonl_seconds,
        sqlite_submit_seconds,
        sqlite_finalize_seconds,
        doc_pq_seconds,
        chunk_pq_seconds,
        hash_seconds,
    )
    return outputs + [sums]


def build_legacy_archive(repository: Path, legacy_dirs: list[str], artifacts: Path) -> Path | None:
    """Archive legacy collection directories before the atomic snapshot is published."""
    sources = [repository / name for name in legacy_dirs if (repository / name).is_dir()]
    if not sources:
        return None
    import zstandard

    destination = artifacts / "legacy-corpus.tar.zst"
    compressor = zstandard.ZstdCompressor(level=3, threads=WORKER_PROCESSES)
    with _HashingWriter(destination.open("wb")) as sink:
        with (
            compressor.stream_writer(cast(BinaryIO, sink), closefd=False) as tar_stream,
            tarfile.open(fileobj=tar_stream, mode="w|") as archive,
        ):
            for source in sorted(sources):
                for _, path in _iter_sorted_snapshot_files(source):
                    with path.open("rb") as stream:
                        _add_tar_file(archive, path, repository, stream)
        digest = sink.hexdigest()
    sums = artifacts / "SHA256SUMS"
    with sums.open("a", encoding="ascii") as stream:
        stream.write(f"{digest}  {destination.name}\n")
    return destination

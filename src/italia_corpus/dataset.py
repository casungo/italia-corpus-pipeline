"""Source-backed records and bounded search passages; no model required."""

from __future__ import annotations

import hashlib
import json
import os
import re
import sqlite3
import sys
from collections.abc import Callable, Iterable, Iterator
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from dataclasses import fields
from itertools import batched
from pathlib import Path

from .source_conditions import SOURCE_CONDITIONS_BYTES
from .akn import AknFrontmatter, _anchor_tag, _iso_date, format_frontmatter
from .config import WORKER_PROCESSES
from .frontmatter import parse_frontmatter, read_frontmatter

DEFAULT_CHUNK_MAX_CHARS = 1200
_LEGAL_ABBREV_DOT = re.compile(
    r"(?:^|[\s(\[«'\"])("
    r"art|artt|n|nn|c|cc|l|r|d|dl|dpr|dlgs|dm|dpcm|lett|pag|pagg|ss|par|sez|cap|tit|lib|vol"
    r"|ecc|es|v|c\.p|c\.c|c\.p\.c|c\.p\.p|r\.d|r\.d\.l|d\.l|d\.lgs|d\.p\.r|d\.m|d\.p\.c\.m|s\.m\.i"
    r"|[A-Za-z]"
    r")$",
    re.IGNORECASE,
)

ARTICLE = re.compile(
    r'<a id="([^"]+)" data-akn-name="article"(?: data-derived="true")?(?: data-valid-from="([^"]+)")?'
    r'(?: data-valid-to="([^"]+)")?></a>\n(?=#+ )'
)
EMPTY_ANCHOR = re.compile(r'<a\b[^>]*></a>')
MARKDOWN_LINK = re.compile(r'\[([^\]]+)\]\([^)]+\)')
VOLATILE_FIELDS = ("snapshot_date", "preserved", "preservation_reason", "acquisito_il")
METADATA_FIELDS = tuple(field.name for field in fields(AknFrontmatter))
DOCUMENT_FIELDS = METADATA_FIELDS + (
    "schema_version", "vigente", "path", "canonical_urn", "covered_by_normattiva",
    "text_complete", "doc_type", "in_force", "end_of_validity", "text",
    "sha256", "collections", "snapshot_date", "preserved", "preservation_reason",
)
CHUNK_FIELDS = (
    "anchor", "version", "valid_from", "valid_to", "kind", "id", "document_urn", "title",
    "part", "source_sha256", "temporal_known", "source_url",
)
_DOC_CONSTANT_CHUNK_FIELDS = tuple(
    field for field in DOCUMENT_FIELDS if field not in ("text", "sha256")
)


def load_json(path: Path, default=None):
    return json.loads(path.read_text(encoding="utf-8")) if path.is_file() else default


def write_json(path: Path, value) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(value, ensure_ascii=False, sort_keys=True, indent=2)
                         + "\n", encoding="utf-8")
    temporary.replace(path)


def document_record_from_akn(
    path: str,
    fm: AknFrontmatter,
    body: str,
    *,
    collections: list[str] | None = None,
    canonical_urn: str | None = None,
    covered_by_normattiva: bool | None = None,
    text_complete: bool | None = None,
    doc_type: str | None = None,
    in_force: bool | None = None,
    end_of_validity: str | None = None,
    snapshot_date: str | None = None,
    fallback: dict | None = None,
) -> dict:
    """Build a document record directly from parsed AKN frontmatter and body without YAML round-trip."""
    metadata: dict[str, object] = {}
    for key in METADATA_FIELDS:
        value = getattr(fm, key)
        metadata[key] = None if value == "null" else value
    urn = metadata.get("urn")
    if not urn or not isinstance(urn, str):
        raise ValueError(f"missing URN: {path}")
    digest = hashlib.sha256()
    digest.update(format_frontmatter(fm).encode("utf-8"))
    digest.update(body.encode("utf-8"))
    digest.update(b"\n")
    fonte = metadata.get("fonte") or "Normattiva"
    fonte_url = metadata.get("fonte_url") or (
        f"https://www.normattiva.it/uri-res/N2Ls?{urn}" if urn.startswith("urn:nir:")
        else None
    )
    return metadata | {
        "schema_version": 5, "vigente": fm.vigente,
        "urn": urn, "path": path, "canonical_urn": canonical_urn or urn,
        "covered_by_normattiva": covered_by_normattiva,
        "text_complete": text_complete,
        "doc_type": doc_type,
        "in_force": in_force,
        "end_of_validity": end_of_validity,
        "text": body.strip(),
        "sha256": digest.hexdigest(),
        "collections": collections or [], "fonte": fonte,
        "fonte_url": fonte_url,
        "snapshot_date": snapshot_date, "preserved": bool(fallback),
        "preservation_reason": (fallback or {}).get("reason"),
    }


def document_record(
    path: str,
    raw: str,
    *,
    collections: list[str] | None = None,
    canonical_urn: str | None = None,
    covered_by_normattiva: bool | None = None,
    text_complete: bool | None = None,
    doc_type: str | None = None,
    in_force: bool | None = None,
    end_of_validity: str | None = None,
    snapshot_date: str | None = None,
    fallback: dict | None = None,
) -> dict:
    metadata = {k: None if v == "null" else v for k, v in parse_frontmatter(raw, path).items()}
    for key in METADATA_FIELDS:
        metadata.setdefault(key, None)
    urn = metadata.get("urn")
    if not urn:
        raise ValueError(f"missing URN: {path}")
    sep = raw.find("\n---\n")
    body = (raw[sep + 5:] if sep != -1 else raw).strip()
    return metadata | {
        "schema_version": 5, "vigente": metadata.get("vigente") == "true",
        "urn": urn, "path": path, "canonical_urn": canonical_urn or urn,
        "covered_by_normattiva": covered_by_normattiva,
        "text_complete": text_complete,
        "doc_type": doc_type,
        "in_force": in_force,
        "end_of_validity": end_of_validity,
        "text": body,
        "sha256": hashlib.sha256(raw.encode()).hexdigest(),
        "collections": collections or [], "fonte": metadata.get("fonte") or "Normattiva",
        "fonte_url": metadata.get("fonte_url") or (
            f"https://www.normattiva.it/uri-res/N2Ls?{urn}" if urn.startswith("urn:nir:")
            else None
        ),
        "snapshot_date": snapshot_date, "preserved": bool(fallback),
        "preservation_reason": (fallback or {}).get("reason"),
    }


def document_records(snapshot: Path, *, include_originals: bool = True) -> Iterator[dict]:
    manifest = load_json(snapshot / "manifest.json", {})
    memberships: dict[str, list[str]] = {}
    for path in sorted((snapshot / "collections").glob("*.json")):
        collection = load_json(path)
        for urn in collection["urns"]:
            memberships.setdefault(urn, []).append(collection["name"])
    preserved = {row["urn"]: row for row in manifest.get("fallbacks", []) if row.get("urn")}
    frozen = {row["collection"] for row in manifest.get("fallbacks", []) if not row.get("urn")}
    aliases_path = snapshot / "source-aliases.json"
    has_aliases = aliases_path.is_file()
    aliases = load_json(aliases_path, {})
    gazzetta = {s["urn"]: s for s in load_json(snapshot / "gazzetta-provenance.json", {}).get("acts", {}).values()}
    atti_dir = snapshot / "atti"
    paths = [
        atti_dir / name
        for name in sorted(entry.name for entry in os.scandir(atti_dir) if entry.name.endswith(".md"))
    ]
    if include_originals and (snapshot / "originals").is_dir():
        paths.extend(sorted((snapshot / "originals").rglob("*.md")))
    seen: dict[str, str] = {}

    def _read_one(path: Path) -> tuple[Path, dict, str]:
        relative = path.relative_to(snapshot)
        with path.open("rb") as stream:
            raw = stream.read().decode("utf-8")
        if "\r" in raw:
            raw = raw.replace("\r\n", "\n").replace("\r", "\n")
        document = document_record(relative.as_posix(), raw)
        body_hash = hashlib.sha256(document["text"].encode()).hexdigest()
        return relative, document, body_hash

    def _iter_parsed() -> Iterator[tuple[Path, dict, str]]:
        if len(paths) < 256:
            for path in paths:
                yield _read_one(path)
            return
        workers = min(4, max(1, os.cpu_count() or 1))
        with ThreadPoolExecutor(max_workers=workers) as pool:
            for chunk in batched(paths, 256):
                yield from pool.map(_read_one, chunk)

    for relative, document, body_hash in _iter_parsed():
        urn = document["urn"]
        if urn in seen:
            if body_hash != seen[urn]:
                raise ValueError(f"conflicting representations for the same document identity: {urn}")
            continue
        seen[urn] = body_hash
        collections = memberships.get(urn, [])
        fallback = preserved.get(urn)
        if not fallback and frozen.intersection(collections):
            fallback = {"reason": "collection fallback"}
        covered: bool | None = (
            True if document["fonte"] == "Normattiva"
            else (urn in aliases if has_aliases and relative.parts[0] == "originals" else None)
        )
        yield document | {
            "canonical_urn": aliases.get(urn, urn),
            "covered_by_normattiva": covered,
            "text_complete": gazzetta.get(urn, {}).get("text_complete"),
            "collections": collections,
            "snapshot_date": manifest.get("coverage_date"),
            "preserved": bool(fallback), "preservation_reason": (fallback or {}).get("reason"),
        }


type ArticleValidity = dict[tuple[str, str], tuple[str | None, str | None]]


def fallback_valid_from(document: dict) -> str | None:
    entry = _iso_date(document.get("entrata_in_vigore"))
    return entry if document.get("versione_data") in (None, "null", entry) else None


def article_records(
    document: dict, *, article_validity: ArticleValidity | None = None,
) -> Iterator[dict]:
    body = document["text"]
    matches = list(ARTICLE.finditer(body)) if 'data-akn-name="article"' in body else []
    if not matches:
        yield {"anchor": "documento", "version": 1, "valid_from": None,
               "valid_to": None, "text": body, "kind": "document"}
        return
    fallback = fallback_valid_from(document)
    versions: dict[str, int] = {}
    preamble = body[:matches[0].start()].strip()
    if preamble:
        yield {"anchor": "preambolo", "version": 1, "valid_from": None,
               "valid_to": None, "text": preamble, "kind": "preamble"}
    last = len(matches) - 1
    body_len = len(body)
    for index, match in enumerate(matches):
        end = matches[index + 1].start() if index < last else body_len
        anchor = match[1]
        version = versions.get(anchor, 0) + 1
        versions[anchor] = version
        start, stop = match[2], match[3]
        if start is None and article_validity and document.get("urn"):
            start, end_date = article_validity.get((document["urn"], anchor), (None, None))
            stop = stop or end_date
        yield {"anchor": anchor, "version": version,
               "valid_from": _iso_date(start or fallback), "valid_to": _iso_date(stop),
               "text": body[match.end():end].strip(), "kind": "article"}


def _sentence_boundary(text: str, low: int, stop: int) -> int:
    """Return the exclusive end index after a genuine sentence-ending period in [low, stop)."""
    cursor = stop
    while cursor > low:
        dot = text.rfind(". ", low, cursor)
        if dot < low:
            break
        prefix = text[max(0, dot - 16):dot]
        if not _LEGAL_ABBREV_DOT.search(prefix):
            return dot + 1
        cursor = dot
    return -1


def _article_heading_prefix(text: str, max_chars: int) -> str:
    """Return the leading Markdown heading line to repeat on continuation chunks."""
    first_line, sep, _ = text.partition("\n")
    if not sep or not first_line.startswith("#"):
        return ""
    prefix = first_line.strip() + "\n\n"
    return prefix if len(prefix) <= max_chars // 3 else ""


def _pieces(
    text: str, max_chars: int, *, continuation_prefix: str = "",
) -> Iterator[str]:
    start, end = 0, len(text)
    while start < end and text[start].isspace():
        start += 1
    while start < end and text[end - 1].isspace():
        end -= 1
    if start >= end:
        return
    prefix = continuation_prefix if len(continuation_prefix) <= max_chars // 3 else ""
    part = 0
    while start < end:
        active_prefix = prefix if part > 0 else ""
        budget = max_chars - len(active_prefix)
        if end - start <= budget:
            yield active_prefix + text[start:end]
            return
        stop = start + budget
        low = start + budget // 2
        para = text.rfind("\n\n", start, stop)
        sent = _sentence_boundary(text, low, stop)
        boundary = max(para, sent)
        if boundary < low:
            boundary = text.rfind(" ", start, stop)
        if boundary <= start:
            boundary = stop
        piece = text[start:boundary].strip()
        if piece:
            yield active_prefix + piece
            part += 1
        start = boundary
        while start < end and text[start].isspace():
            start += 1
        while start < end and text[end - 1].isspace():
            end -= 1


def _clean_article_text(text: str) -> str:
    if "<a" in text:
        text = EMPTY_ANCHOR.sub("", text)
    if "](" in text:
        text = MARKDOWN_LINK.sub(r"\1", text)
    return text.strip()


def _document_title(document: dict) -> str:
    return " · ".join(str(x) for x in (
        document.get("tipo"), document.get("numero"), document.get("data"),
        document.get("titolo"),
    ) if x)


def chunk_records(
    document: dict, max_chars: int = DEFAULT_CHUNK_MAX_CHARS,
    *, article_validity: ArticleValidity | None = None,
) -> Iterator[dict]:
    if max_chars < 100:
        raise ValueError("max_chars must be at least 100")
    title = _document_title(document)
    urn = document["urn"]
    source_sha256 = document.get("sha256")
    source_url = document.get("fonte_url")
    base_hash = hashlib.sha256((title + "\n").encode("utf-8"))
    metadata = {key: value for key, value in document.items() if key != "text"}
    for article in article_records(document, article_validity=article_validity):
        text = _clean_article_text(article["text"])
        article_metadata = metadata | article
        anchor = article["anchor"]
        version = article["version"]
        temporal_known = bool(article["valid_from"])
        prefix = f"{urn}#{anchor}:{version}:"
        cont_prefix = _article_heading_prefix(text, max_chars)
        for number, piece in enumerate(_pieces(text, max_chars, continuation_prefix=cont_prefix)):
            digest = base_hash.copy()
            digest.update(piece.encode("utf-8"))
            yield article_metadata | {
                "id": f"{prefix}{number}", "document_urn": urn, "text": piece,
                "title": title, "part": number,
                "sha256": digest.hexdigest(),
                "source_sha256": source_sha256,
                "temporal_known": temporal_known,
                "source_url": source_url,
            }


def append_chunks_columnar(
    columns: dict[str, list],
    document: dict,
    max_chars: int = DEFAULT_CHUNK_MAX_CHARS,
    *, article_validity: ArticleValidity | None = None,
) -> tuple[int, int, int]:
    """Append a document's chunks directly into columnar lists.

    Returns ``(chunk_count, known_start_count, total_text_bytes)``.
    """
    if max_chars < 100:
        raise ValueError("max_chars must be at least 100")
    title = _document_title(document)
    urn = document["urn"]
    source_sha256 = document.get("sha256")
    source_url = document.get("fonte_url")
    base_hash = hashlib.sha256((title + "\n").encode("utf-8"))

    col_id = columns["id"]
    col_text = columns["text"]
    col_part = columns["part"]
    col_sha256 = columns["sha256"]
    col_anchor = columns["anchor"]
    col_version = columns["version"]
    col_valid_from = columns["valid_from"]
    col_valid_to = columns["valid_to"]
    col_kind = columns["kind"]
    col_temporal = columns["temporal_known"]

    doc_chunks = 0
    known_start = 0
    text_bytes = 0

    for article in article_records(document, article_validity=article_validity):
        text = _clean_article_text(article["text"])
        cont_prefix = _article_heading_prefix(text, max_chars)
        pieces = list(_pieces(text, max_chars, continuation_prefix=cont_prefix))
        count = len(pieces)
        if not count:
            continue
        anchor = article["anchor"]
        version = article["version"]
        valid_from = article["valid_from"]
        valid_to = article["valid_to"]
        kind = article["kind"]
        temporal_known = bool(valid_from)
        prefix = f"{urn}#{anchor}:{version}:"
        for number, piece in enumerate(pieces):
            piece_bytes = piece.encode("utf-8")
            text_bytes += len(piece_bytes)
            digest = base_hash.copy()
            digest.update(piece_bytes)
            col_id.append(f"{prefix}{number}")
            col_text.append(piece)
            col_part.append(number)
            col_sha256.append(digest.hexdigest())
        col_anchor.extend([anchor] * count)
        col_version.extend([version] * count)
        col_valid_from.extend([valid_from] * count)
        col_valid_to.extend([valid_to] * count)
        col_kind.extend([kind] * count)
        col_temporal.extend([temporal_known] * count)
        doc_chunks += count
        if temporal_known:
            known_start += count

    if doc_chunks:
        for field in _DOC_CONSTANT_CHUNK_FIELDS:
            columns[field].extend([document.get(field)] * doc_chunks)
        columns["document_urn"].extend([urn] * doc_chunks)
        columns["title"].extend([title] * doc_chunks)
        columns["source_sha256"].extend([source_sha256] * doc_chunks)
        columns["source_url"].extend([source_url] * doc_chunks)

    return doc_chunks, known_start, text_bytes


@contextmanager
def open_index(path: Path) -> Iterator[sqlite3.Connection]:
    new = not path.exists()
    db = sqlite3.connect(path)
    if new:
        db.execute("PRAGMA journal_mode=WAL")
    db.execute("PRAGMA cache_size=-65536")
    db.row_factory = sqlite3.Row
    db.executescript("""
        CREATE TABLE IF NOT EXISTS index_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS indexed_documents (urn TEXT PRIMARY KEY, sha256 TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS chunks (
            id TEXT PRIMARY KEY, document_urn TEXT NOT NULL, anchor TEXT NOT NULL,
            valid_from TEXT, valid_to TEXT, temporal_known INTEGER NOT NULL,
            fonte TEXT, fonte_versione TEXT, tipo TEXT, data TEXT,
            title TEXT NOT NULL, text TEXT NOT NULL, sha256 TEXT NOT NULL, record TEXT NOT NULL,
            fts_rowid INTEGER
        );
        CREATE INDEX IF NOT EXISTS chunk_documents ON chunks(document_urn);
        CREATE INDEX IF NOT EXISTS chunk_validity ON chunks(valid_from,valid_to);
        CREATE VIRTUAL TABLE IF NOT EXISTS chunks_fts USING fts5(id UNINDEXED, title, text);
    """)
    if new:
        db.execute("INSERT INTO chunks_fts(chunks_fts, rank) VALUES('pgsz', 16384)")
        db.execute("INSERT OR IGNORE INTO index_meta VALUES ('storage_schema','2')")
        db.commit()
    try:
        with db:
            yield db
    finally:
        db.close()


def parquet_schema(keys: Iterable[str]):
    import pyarrow as pa

    return pa.schema([
        (key, pa.list_(pa.string()) if key == "collections" else
         pa.bool_() if key in {
             "vigente", "preserved", "temporal_known", "text_complete", "covered_by_normattiva",
             "in_force",
         } else
         pa.int64() if key in {"schema_version", "version", "part"} else pa.string())
        for key in keys
    ])


@contextmanager
def _parquet_rows(target: Path, batch_size: int) -> Iterator[Callable[[dict], None]]:
    import pyarrow as pa
    import pyarrow.parquet as pq

    pa.set_cpu_count(WORKER_PROCESSES)
    columns: dict[str, list] | None = None
    keys: tuple[str, ...] = ()
    row_count = 0
    text_bytes = 0
    byte_limit = 64 * 1024**2
    writer = None
    pending: Future[None] | None = None
    executor = ThreadPoolExecutor(max_workers=1)

    def write_batch(table_cols: dict[str, list], pq_writer: pq.ParquetWriter) -> None:
        pq_writer.write_table(pa.Table.from_pydict(table_cols, schema=pq_writer.schema))

    def flush(*, wait: bool = False) -> None:
        nonlocal columns, row_count, text_bytes, pending
        if pending is not None:
            fut, pending = pending, None
            fut.result()
        if row_count and columns is not None and writer is not None:
            batch_cols = columns
            columns = {key: [] for key in keys}
            row_count = 0
            text_bytes = 0
            if wait:
                write_batch(batch_cols, writer)
            else:
                pending = executor.submit(write_batch, batch_cols, writer)

    def append(row: dict) -> None:
        nonlocal writer, columns, keys, row_count, text_bytes
        if writer is None:
            keys = tuple(row.keys())
            # Keep stable types even if the first batch has only nulls in some fields.
            writer = pq.ParquetWriter(
                target, parquet_schema(keys), compression="zstd", compression_level=3,
            )
            columns = {key: [] for key in keys}
        size = len((row.get("text") or "").encode())
        if row_count and text_bytes + size > byte_limit:
            flush()
        assert columns is not None
        for key in keys:
            columns[key].append(row.get(key))
        row_count += 1
        text_bytes += size
        if row_count == batch_size or text_bytes >= byte_limit:
            flush()

    try:
        yield append
        flush(wait=True)
        if writer is None:
            pq.write_table(pa.table({}), target, compression="zstd", compression_level=3)
    finally:
        if pending is not None:
            try:
                pending.result()
            except BaseException:
                pass
        executor.shutdown(wait=True)
        if writer is not None:
            writer.close()


def _parquet(jsonl: Path, target: Path) -> None:
    with jsonl.open(encoding="utf-8") as stream, _parquet_rows(target, 1000) as append:
        for line in stream:
            append(json.loads(line))


@contextmanager
def _export_records(
    destination: Path, name: str, batch_size: int,
) -> Iterator[Callable[[dict], None]]:
    with (destination / f"{name}.jsonl.partial").open("w", encoding="utf-8", buffering=262144) as stream, \
            _parquet_rows(destination / f"{name}.parquet.partial", batch_size) as append:

        def write(row: dict) -> None:
            stream.write(json.dumps(row, ensure_ascii=False) + "\n")
            append(row)

        yield write


def _chunk_record(row: sqlite3.Row, document: dict | None, slim: bool) -> dict:
    record = json.loads(row["record"])
    if document is None:
        return record
    if not slim:
        return record | {key: document.get(key) for key in (*VOLATILE_FIELDS, "source_sha256")}
    return document | {
        "anchor": row["anchor"], "version": record["version"], "valid_from": row["valid_from"],
        "valid_to": row["valid_to"], "text": row["text"], "kind": record["kind"], "id": row["id"],
        "document_urn": row["document_urn"], "title": row["title"], "part": record["part"],
        "sha256": row["sha256"], "temporal_known": bool(row["temporal_known"]),
        "source_url": document.get("fonte_url"),
    }


def _flush_chunk_buffers(
    db: sqlite3.Connection,
    fts_rows: list[tuple],
    chunk_rows: list[tuple],
) -> None:
    if not chunk_rows:
        return
    db.executemany("INSERT INTO chunks_fts(rowid,id,title,text) VALUES (?,?,?,?)", fts_rows)
    db.executemany("""
        INSERT INTO chunks (
            id,document_urn,anchor,valid_from,valid_to,temporal_known,fonte,fonte_versione,
            tipo,data,title,text,sha256,record,fts_rowid
        ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
    """, chunk_rows)
    fts_rows.clear()
    chunk_rows.clear()


def _buffer_chunks(
    chunks: list[dict],
    slim: bool,
    next_rowid: int,
    fts_rows: list[tuple],
    chunk_rows: list[tuple],
) -> int:
    for chunk in chunks:
        rowid = next_rowid
        next_rowid += 1
        fts_rows.append((rowid, chunk["id"], chunk["title"], chunk["text"]))
        chunk_rows.append((
            chunk["id"], chunk["document_urn"], chunk["anchor"], chunk["valid_from"],
            chunk["valid_to"], chunk["temporal_known"], chunk["fonte"], chunk.get("fonte_versione"),
            chunk.get("tipo"), chunk.get("data"), chunk["title"], chunk["text"], chunk["sha256"],
            json.dumps(
                {key: chunk[key] for key in ("version", "kind", "part")} if slim else chunk,
                ensure_ascii=False,
            ),
            rowid,
        ))
    return next_rowid


def _export_chunk_dict(chunk: dict, metadata: dict, slim: bool) -> dict:
    if not slim:
        return chunk | {key: metadata.get(key) for key in (*VOLATILE_FIELDS, "source_sha256")}
    return metadata | {
        "anchor": chunk["anchor"], "version": chunk["version"], "valid_from": chunk["valid_from"],
        "valid_to": chunk["valid_to"], "text": chunk["text"], "kind": chunk["kind"],
        "id": chunk["id"], "document_urn": chunk["document_urn"], "title": chunk["title"],
        "part": chunk["part"], "sha256": chunk["sha256"],
        "temporal_known": bool(chunk["temporal_known"]),
        "source_url": metadata.get("fonte_url"),
    }


def _insert_chunks(
    db: sqlite3.Connection, document: dict, max_chars: int, slim: bool, next_rowid: int,
) -> int:
    fts_rows: list[tuple] = []
    chunk_rows: list[tuple] = []
    for batch in batched(chunk_records(document, max_chars), 512):
        next_rowid = _buffer_chunks(list(batch), slim, next_rowid, fts_rows, chunk_rows)
        _flush_chunk_buffers(db, fts_rows, chunk_rows)
    return next_rowid


def _delete_chunks(db: sqlite3.Connection, urns: tuple[str, ...]) -> None:
    placeholders = ",".join("?" for _ in urns)
    # FTS5 can use the rowid constraint for each deletion on both index schemas.
    db.execute(f"""
        DELETE FROM chunks_fts WHERE rowid IN (
            SELECT fts_rowid FROM chunks WHERE document_urn IN ({placeholders})
        )
    """, urns)
    db.execute(f"DELETE FROM chunks WHERE document_urn IN ({placeholders})", urns)


def _restore_fts_rowids(db: sqlite3.Connection) -> None:
    db.execute("ALTER TABLE chunks ADD COLUMN fts_rowid INTEGER")
    # Older databases assigned FTS rowids independently of chunks.
    db.execute("""
        UPDATE chunks SET fts_rowid=chunks_fts.rowid FROM chunks_fts
        WHERE chunks.id=chunks_fts.id
    """)


def _write_indexed_documents(db: sqlite3.Connection, rows: list[tuple[str, str, str]]) -> None:
    db.executemany("""
        INSERT INTO indexed_documents (urn, sha256, document_record) VALUES (?,?,?)
        ON CONFLICT(urn) DO UPDATE SET sha256=excluded.sha256, document_record=excluded.document_record
        WHERE indexed_documents.sha256<>excluded.sha256
           OR indexed_documents.document_record IS NOT excluded.document_record
    """, rows)
    rows.clear()


def _document_fingerprint(document: dict, volatile: set[str]) -> str:
    text_digest = hashlib.sha256(document["text"].encode("utf-8")).hexdigest()
    stable = {
        k: v for k, v in document.items()
        if k not in volatile and k != "text"
    }
    stable["text_sha256"] = text_digest
    return hashlib.sha256(
        json.dumps(stable, sort_keys=True, ensure_ascii=False).encode("utf-8")
    ).hexdigest()


def prepare_dataset(
    snapshot: Path, destination: Path, max_chars: int = DEFAULT_CHUNK_MAX_CHARS,
    *, index_only: bool = False,
) -> dict:
    if not (snapshot / "atti").is_dir():
        raise ValueError("snapshot must contain atti/")
    if max_chars < 100:
        raise ValueError("max_chars must be at least 100")
    destination.mkdir(parents=True, exist_ok=True)
    database = destination / "search.sqlite"
    changed = documents = 0
    with open_index(database) as db, ExitStack() as exports:
        db.execute("INSERT OR REPLACE INTO index_meta VALUES ('dataset_ready','false')")
        configuration = json.dumps({"schema": 3, "max_chars": max_chars}, sort_keys=True)
        old = db.execute("SELECT value FROM index_meta WHERE key='chunking'").fetchone()
        rebuild = old is None or old[0] != configuration
        storage = db.execute("SELECT value FROM index_meta WHERE key='storage_schema'").fetchone()
        slim = storage is not None and storage[0] == "2"
        if not any(row["name"] == "document_record" for row in
                   db.execute("PRAGMA table_info(indexed_documents)")):
            db.execute("ALTER TABLE indexed_documents ADD COLUMN document_record TEXT")
        has_fts_rowids = any(row["name"] == "fts_rowid" for row in
                             db.execute("PRAGMA table_info(chunks)"))
        if rebuild:
            db.execute("DELETE FROM chunks_fts")
            db.execute("DELETE FROM chunks")
            db.execute("DELETE FROM indexed_documents")
        db.execute("INSERT OR REPLACE INTO index_meta VALUES ('chunking',?)", (configuration,))
        db.commit()

        prior = dict(db.execute("SELECT urn,sha256 FROM indexed_documents"))
        seen: set[str] = set()
        indexed: list[tuple[str, str, str]] = []
        fts_buffer: list[tuple] = []
        chunk_buffer: list[tuple] = []
        volatile = {*VOLATILE_FIELDS, "sha256"}
        next_rowid = 1
        if not index_only:
            write_document = exports.enter_context(_export_records(destination, "documents", 2048))
            write_chunk = exports.enter_context(_export_records(destination, "chunks", 8192))
        db.execute("PRAGMA synchronous=NORMAL")
        tx_docs = 0
        for doc_batch in batched(document_records(snapshot), 256):
            if tx_docs == 0:
                db.execute("BEGIN IMMEDIATE")
                last = db.execute("SELECT rowid FROM chunks_fts ORDER BY rowid DESC LIMIT 1").fetchone()
                next_rowid = max(0, last[0]) + 1 if last else 1
            batch_entries: list[tuple[dict, dict, list[dict] | None]] = []
            unchanged_urns: list[str] = []
            for document in doc_batch:
                documents += 1
                tx_docs += 1
                if documents % 5000 == 0:
                    print(f"prepared {documents} documents", file=sys.stderr, flush=True)
                urn = document["urn"]
                seen.add(urn)
                fingerprint = _document_fingerprint(document, volatile)
                fresh_chunks: list[dict] | None = None
                if prior.get(urn) != fingerprint:
                    changed += 1
                    if not has_fts_rowids:
                        _restore_fts_rowids(db)
                        has_fts_rowids = True
                    if urn in prior:
                        _flush_chunk_buffers(db, fts_buffer, chunk_buffer)
                        _delete_chunks(db, (urn,))
                    fresh_chunks = list(chunk_records(document, max_chars))
                    next_rowid = _buffer_chunks(fresh_chunks, slim, next_rowid, fts_buffer, chunk_buffer)
                    if len(chunk_buffer) >= 4096:
                        _flush_chunk_buffers(db, fts_buffer, chunk_buffer)
                elif not index_only:
                    unchanged_urns.append(urn)
                metadata = {k: v for k, v in document.items() if k not in {"text", "sha256"}}
                metadata["source_sha256"] = document["sha256"]
                indexed.append((urn, fingerprint, json.dumps(metadata, ensure_ascii=False)))
                if not index_only:
                    batch_entries.append((document, metadata, fresh_chunks))
            if not index_only:
                cached_by_urn: dict[str, list[sqlite3.Row]] = {}
                if unchanged_urns:
                    placeholders = ",".join("?" for _ in unchanged_urns)
                    for row in db.execute(f"""
                        SELECT id,document_urn,anchor,valid_from,valid_to,temporal_known,
                               title,text,sha256,record
                        FROM chunks WHERE document_urn IN ({placeholders})
                        ORDER BY document_urn, id
                    """, unchanged_urns):
                        cached_by_urn.setdefault(row["document_urn"], []).append(row)
                for document, metadata, fresh_chunks in batch_entries:
                    write_document(document)
                    if fresh_chunks is not None:
                        for chunk in sorted(fresh_chunks, key=lambda item: item["id"]):
                            write_chunk(_export_chunk_dict(chunk, metadata, slim))
                    else:
                        for row in cached_by_urn.get(document["urn"], ()):
                            write_chunk(_chunk_record(row, metadata, slim))
            if tx_docs >= 1000:
                _flush_chunk_buffers(db, fts_buffer, chunk_buffer)
                _write_indexed_documents(db, indexed)
                db.commit()
                tx_docs = 0

        _flush_chunk_buffers(db, fts_buffer, chunk_buffer)
        _write_indexed_documents(db, indexed)
        removed = prior.keys() - seen
        if removed and not has_fts_rowids:
            _restore_fts_rowids(db)
        for urns in batched(sorted(removed), 512):
            _delete_chunks(db, urns)
            db.executemany("DELETE FROM indexed_documents WHERE urn=?", ((urn,) for urn in urns))
        # valid_from is an ISO date or NULL. Both counts fit in the validity index.
        chunks, known = db.execute("SELECT count(*), count(valid_from) FROM chunks").fetchone()
    if not index_only:
        for name in ("documents", "chunks"):
            for suffix in ("jsonl", "parquet"):
                (destination / f"{name}.{suffix}.partial").replace(destination / f"{name}.{suffix}")
    result = {"schema_version": 1, "documents": documents, "chunks": chunks,
              "changed_documents": changed, "removed_documents": len(removed), "max_chars": max_chars,
              "passages_with_known_start": known,
              "passages_with_unknown_start": chunks - known,
              "source_conditions": "SOURCE_CONDITIONS.md"}

    (destination / "SOURCE_CONDITIONS.md").write_bytes(SOURCE_CONDITIONS_BYTES)
    write_json(destination / "dataset.json", result)
    with open_index(database) as db:
        db.execute("INSERT OR REPLACE INTO index_meta VALUES ('dataset_ready','true')")
        db.commit()
        db.execute("PRAGMA wal_checkpoint(PASSIVE)")
    return result


def prepare_benchmark_sample(snapshot: Path, questions: Path, destination: Path) -> dict:
    """Include target articles in full and a deterministic, dispersed set of distractors."""
    import shutil

    if destination.exists():
        raise ValueError("benchmark sample destination must not exist")
    required: dict[str, set[str]] = {}
    for line in questions.read_text(encoding="utf-8").splitlines():
        question = json.loads(line)
        for target in question.get("relevant", []):
            required.setdefault(target["urn"], set()).add(target["anchor"])
    selected = set()
    target_dir = destination / "atti"
    target_dir.mkdir(parents=True)
    files = sorted((snapshot / "atti").glob("*.md"))
    index = load_json(snapshot / "urn-index.json", {}).get("documents", {})
    target_files = [snapshot / index[urn]["path"] for urn in required if urn in index]
    if len(target_files) != len(required):
        target_files = files
    for path in target_files:
        if not path.resolve().is_relative_to(snapshot.resolve()):
            raise ValueError("benchmark source path escapes the snapshot")
        metadata = read_frontmatter(path)
        urn = metadata.get("urn")
        if urn not in required:
            continue
        raw = path.read_text(encoding="utf-8")
        articles = {a["anchor"]: a for a in article_records({"text": raw.split("\n---\n", 1)[-1]})}
        if missing := required[urn] - articles.keys():
            raise ValueError(f"benchmark targets missing: {urn}: {sorted(missing)}")
        body = "\n\n".join(
            _anchor_tag(anchor, articles[anchor]["valid_from"], articles[anchor]["valid_to"], "article")
            + "\n" + articles[anchor]["text"]
            for anchor in sorted(required[urn])
        )
        (target_dir / path.name).write_text(raw.split("\n---\n", 1)[0] + "\n---\n" + body + "\n", encoding="utf-8")
        selected.add(urn)
    if selected != required.keys():
        raise ValueError(f"benchmark acts missing: {sorted(required.keys() - selected)}")
    for path in files[::max(1, len(files) // 400)]:
        if not (target_dir / path.name).exists() and path.stat().st_size < 20000:
            shutil.copy2(path, target_dir / path.name)
    manifest = load_json(snapshot / "manifest.json", {})
    write_json(destination / "manifest.json", {
        "coverage_date": manifest.get("coverage_date"), "fallbacks": manifest.get("fallbacks", []),
        "sample": True, "selection": "target articles plus up to 400 dispersed acts smaller than 20 KB",
        "benchmark_sha256": hashlib.sha256(questions.read_bytes()).hexdigest(),
    })
    return {"documents": len(list(target_dir.glob("*.md"))), "target_acts": len(selected)}

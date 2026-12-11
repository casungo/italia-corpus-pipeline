"""Source-backed records and bounded search passages; no model required."""

from __future__ import annotations

import hashlib
import json
import re
import sqlite3
import sys
from collections import Counter
from collections.abc import Iterable, Iterator
from contextlib import contextmanager
from dataclasses import fields
from pathlib import Path

from .akn import AknFrontmatter, _anchor_tag, _iso_date
from .frontmatter import parse_frontmatter, read_frontmatter

ARTICLE = re.compile(
    r'<a id="([^"]+)" data-akn-name="article"(?: data-valid-from="([^"]+)")?'
    r'(?: data-valid-to="([^"]+)")?></a>\n(?=#+ )'
)
METADATA_FIELDS = tuple(field.name for field in fields(AknFrontmatter))
DOCUMENT_FIELDS = METADATA_FIELDS + (
    "schema_version", "vigente", "path", "canonical_urn", "text_complete", "text",
    "sha256", "collections", "snapshot_date", "preserved", "preservation_reason",
)
CHUNK_FIELDS = (
    "anchor", "version", "valid_from", "valid_to", "kind", "id", "document_urn", "title",
    "part", "source_sha256", "temporal_known", "source_url",
)


def load_json(path: Path, default=None):
    return json.loads(path.read_text(encoding="utf-8")) if path.is_file() else default


def write_json(path: Path, value) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(value, ensure_ascii=False, sort_keys=True, indent=2)
                         + "\n", encoding="utf-8")
    temporary.replace(path)


def document_record(
    path: str,
    raw: str,
    *,
    collections: list[str] | None = None,
    canonical_urn: str | None = None,
    text_complete: bool | None = None,
    snapshot_date: str | None = None,
    fallback: dict | None = None,
) -> dict:
    metadata = {k: None if v == "null" else v for k, v in parse_frontmatter(raw, path).items()}
    for key in METADATA_FIELDS:
        metadata.setdefault(key, None)
    urn = metadata.get("urn")
    if not urn:
        raise ValueError(f"missing URN: {path}")
    return metadata | {
        "schema_version": 5, "vigente": metadata.get("vigente") == "true",
        "urn": urn, "path": path, "canonical_urn": canonical_urn or urn,
        "text_complete": text_complete,
        "text": raw.split("\n---\n", 1)[-1].strip(),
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
    aliases = load_json(snapshot / "source-aliases.json", {})
    gazzetta = {s["urn"]: s for s in load_json(snapshot / "gazzetta-provenance.json", {}).get("acts", {}).values()}
    paths = sorted((snapshot / "atti").glob("*.md"))
    if include_originals:
        paths.extend(sorted((snapshot / "originals").rglob("*.md")))
    seen: dict[str, str] = {}
    for path in paths:
        document = document_record(path.relative_to(snapshot).as_posix(),
                                   path.read_text(encoding="utf-8"))
        urn = document["urn"]
        body_hash = hashlib.sha256(document["text"].encode()).hexdigest()
        if urn in seen:
            if body_hash != seen[urn]:
                raise ValueError(f"conflicting representations for the same document identity: {urn}")
            continue
        seen[urn] = body_hash
        collections = memberships.get(urn, [])
        fallback = preserved.get(urn)
        if not fallback and frozen.intersection(collections):
            fallback = {"reason": "collection fallback"}
        yield document | {
            "canonical_urn": aliases.get(urn, urn),
            "text_complete": gazzetta.get(urn, {}).get("text_complete"),
            "collections": collections,
            "snapshot_date": manifest.get("coverage_date"),
            "preserved": bool(fallback), "preservation_reason": (fallback or {}).get("reason"),
        }


def article_records(document: dict) -> Iterator[dict]:
    body = document["text"]
    matches = list(ARTICLE.finditer(body))
    versions: Counter[str] = Counter()
    if not matches:
        yield {"anchor": "documento", "version": 1, "valid_from": None,
               "valid_to": None, "text": body, "kind": "document"}
        return
    if body[:matches[0].start()].strip():
        yield {"anchor": "preambolo", "version": 1, "valid_from": None,
               "valid_to": None, "text": body[:matches[0].start()].strip(), "kind": "preamble"}
    for index, match in enumerate(matches):
        end = matches[index + 1].start() if index + 1 < len(matches) else len(body)
        versions[match[1]] += 1
        yield {"anchor": match[1], "version": versions[match[1]],
               "valid_from": _iso_date(match[2]), "valid_to": _iso_date(match[3]),
               "text": body[match.end():end].strip(), "kind": "article"}


def _pieces(text: str, max_chars: int) -> Iterator[str]:
    # shortcut: character bounds are model-independent; the encoder checks token lengths too.
    while len(text) > max_chars:
        boundary = max(text.rfind("\n\n", 0, max_chars), text.rfind(". ", 0, max_chars))
        if boundary < max_chars // 2:
            boundary = text.rfind(" ", 0, max_chars)
        if boundary <= 0:
            boundary = max_chars
        yield text[:boundary].strip()
        text = text[boundary:].strip()
    if text:
        yield text


def chunk_records(document: dict, max_chars: int = 1200) -> Iterator[dict]:
    if max_chars < 100:
        raise ValueError("max_chars must be at least 100")
    for article in article_records(document):
        text = re.sub(r'<a\b[^>]*></a>', '', article["text"])
        text = re.sub(r'\[([^\]]+)\]\([^)]+\)', r'\1', text).strip()
        for number, piece in enumerate(_pieces(text, max_chars)):
            identifier = f"{document['urn']}#{article['anchor']}:{article['version']}:{number}"
            title = " · ".join(str(x) for x in (
                document.get("tipo"), document.get("numero"), document.get("data"),
                document.get("titolo"),
            ) if x)
            yield {key: value for key, value in document.items() if key != "text"} | article | {
                "id": identifier, "document_urn": document["urn"], "text": piece,
                "title": title, "part": number,
                "sha256": hashlib.sha256((title + "\n" + piece).encode()).hexdigest(),
                "source_sha256": document.get("sha256"),
                "temporal_known": bool(article["valid_from"]),
                "source_url": document.get("fonte_url"),
            }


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
    try:
        with db:
            yield db
    finally:
        db.close()


def parquet_schema(keys: Iterable[str]):
    import pyarrow as pa

    return pa.schema([
        (key, pa.list_(pa.string()) if key == "collections" else
         pa.bool_() if key in {"vigente", "preserved", "temporal_known", "text_complete"} else
         pa.int64() if key in {"schema_version", "version", "part"} else pa.string())
        for key in keys
    ])


def _parquet(jsonl: Path, target: Path) -> None:
    import pyarrow as pa
    import pyarrow.parquet as pq

    writer = None
    try:
        with jsonl.open(encoding="utf-8") as stream:
            while rows := [json.loads(line) for _, line in zip(range(1000), stream)]:
                if writer is None:
                    # Read the known scalar/list fields as stable types even in an all-null batch.
                    schema = parquet_schema(rows[0])
                    writer = pq.ParquetWriter(target, schema, compression="zstd")
                writer.write_table(pa.Table.from_pylist(rows, schema=writer.schema))
    finally:
        if writer:
            writer.close()
        else:
            pq.write_table(pa.table({}), target, compression="zstd")


def prepare_dataset(snapshot: Path, destination: Path, max_chars: int = 1200) -> dict:
    if not (snapshot / "atti").is_dir():
        raise ValueError("snapshot must contain atti/")
    destination.mkdir(parents=True, exist_ok=True)
    database = destination / "search.sqlite"
    changed = documents = chunks = 0
    with open_index(database) as db:
        db.execute("INSERT OR REPLACE INTO index_meta VALUES ('dataset_ready','false')")
        configuration = json.dumps({"schema": 1, "max_chars": max_chars}, sort_keys=True)
        old = db.execute("SELECT value FROM index_meta WHERE key='chunking'").fetchone()
        rebuild = old is None or old[0] != configuration
        if not any(row["name"] == "fts_rowid" for row in db.execute("PRAGMA table_info(chunks)")):
            db.execute("ALTER TABLE chunks ADD COLUMN fts_rowid INTEGER")
            if not rebuild:
                # Legacy databases assigned FTS rowids independently of chunks.
                db.execute("""
                    UPDATE chunks SET fts_rowid=chunks_fts.rowid FROM chunks_fts
                    WHERE chunks.id=chunks_fts.id
                """)
        if rebuild:
            db.execute("DELETE FROM chunks_fts")
            db.execute("DELETE FROM chunks")
            db.execute("DELETE FROM indexed_documents")
        db.execute("INSERT OR REPLACE INTO index_meta VALUES ('chunking',?)", (configuration,))
        db.commit()
        db.execute("CREATE TEMP TABLE seen (urn TEXT PRIMARY KEY)")
        with (destination / "documents.jsonl.partial").open("w", encoding="utf-8") as docs, \
                (destination / "chunks.jsonl.partial").open("w", encoding="utf-8") as passages:
            for document in document_records(snapshot):
                documents += 1
                if documents % 5000 == 0:
                    print(f"prepared {documents} documents, {chunks} passages", file=sys.stderr, flush=True)
                if documents % 1000 == 0:
                    db.commit()
                docs.write(json.dumps(document, ensure_ascii=False) + "\n")
                urn = document["urn"]
                db.execute("INSERT INTO seen VALUES (?)", (urn,))
                volatile = {"snapshot_date", "preserved", "preservation_reason", "acquisito_il", "sha256"}
                fingerprint = hashlib.sha256(json.dumps(
                    {k: v for k, v in document.items() if k not in volatile}, sort_keys=True
                ).encode()).hexdigest()
                prior = db.execute("SELECT sha256 FROM indexed_documents WHERE urn=?", (urn,)).fetchone()
                if prior is None or prior[0] != fingerprint:
                    changed += 1
                    if prior is not None:
                        db.execute("""
                            DELETE FROM chunks_fts WHERE rowid IN (
                                SELECT fts_rowid FROM chunks WHERE document_urn=?
                            )
                        """, (urn,))
                        db.execute("DELETE FROM chunks WHERE document_urn=?", (urn,))
                    for chunk in chunk_records(document, max_chars):
                        fts_rowid = db.execute("INSERT INTO chunks_fts VALUES (?,?,?)", (
                            chunk["id"], chunk["title"], chunk["text"],
                        )).lastrowid
                        db.execute("INSERT INTO chunks VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", (
                            chunk["id"], urn, chunk["anchor"], chunk["valid_from"], chunk["valid_to"],
                            chunk["temporal_known"], chunk["fonte"], chunk.get("fonte_versione"),
                            chunk.get("tipo"), chunk.get("data"), chunk["title"], chunk["text"],
                            chunk["sha256"], json.dumps(chunk, ensure_ascii=False), fts_rowid,
                        ))
                    db.execute("INSERT OR REPLACE INTO indexed_documents VALUES (?,?)", (urn, fingerprint))
                for row in db.execute("SELECT id,record FROM chunks WHERE document_urn=? ORDER BY id", (urn,)):
                    chunks += 1
                    record = json.loads(row[1])
                    record.update({k: document.get(k) for k in volatile if k != "sha256"})
                    record["source_sha256"] = document["sha256"]
                    encoded = json.dumps(record, ensure_ascii=False)
                    if encoded != row[1]:
                        db.execute("UPDATE chunks SET record=? WHERE id=?", (encoded, row[0]))
                    passages.write(encoded + "\n")
            removed = db.execute("SELECT count(*) FROM indexed_documents WHERE urn NOT IN (SELECT urn FROM seen)").fetchone()[0]
            if removed:
                removed_chunks = """
                    document_urn IN (
                        SELECT urn FROM indexed_documents WHERE urn NOT IN (SELECT urn FROM seen)
                    )
                """
                db.execute(f"""
                    DELETE FROM chunks_fts WHERE rowid IN (
                        SELECT fts_rowid FROM chunks WHERE {removed_chunks}
                    )
                """)
                db.execute(f"DELETE FROM chunks WHERE {removed_chunks}")
                db.execute("DELETE FROM indexed_documents WHERE urn NOT IN (SELECT urn FROM seen)")
            db.execute("INSERT OR REPLACE INTO index_meta VALUES ('chunking',?)", (configuration,))
            temporal = dict(db.execute("SELECT temporal_known,count(*) FROM chunks GROUP BY temporal_known"))
    for name in ("documents", "chunks"):
        _parquet(destination / f"{name}.jsonl.partial", destination / f"{name}.parquet.partial")
    for name in ("documents", "chunks"):
        for suffix in ("jsonl", "parquet"):
            (destination / f"{name}.{suffix}.partial").replace(destination / f"{name}.{suffix}")
    result = {"schema_version": 1, "documents": documents, "chunks": chunks,
              "changed_documents": changed, "removed_documents": removed, "max_chars": max_chars,
              "passages_with_known_start": temporal.get(1, 0),
              "passages_with_unknown_start": temporal.get(0, 0)}
    from importlib.resources import files

    (destination / "SOURCE_CONDITIONS.md").write_text(
        files("italia_corpus").joinpath("SOURCE_CONDITIONS.md").read_text(encoding="utf-8"),
        encoding="utf-8",
    )
    result["source_conditions"] = "SOURCE_CONDITIONS.md"
    write_json(destination / "dataset.json", result)
    with open_index(database) as db:
        db.execute("INSERT OR REPLACE INTO index_meta VALUES ('dataset_ready','true')")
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

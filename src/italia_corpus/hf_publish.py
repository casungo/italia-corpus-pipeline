"""Stage and publish the Normattiva snapshot and Gazzetta text archive."""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import sqlite3
import time
from collections import deque
from collections.abc import Callable, Iterable, Iterator
from concurrent.futures import Future, ProcessPoolExecutor, ThreadPoolExecutor
from contextlib import closing
from itertools import batched, groupby
from pathlib import Path
from tempfile import TemporaryDirectory

from .source_conditions import SOURCE_CONDITIONS_BYTES
from .akn import RefContext, body_to_markdown, extract_frontmatter, parse_akn_xml
from .config import WORKER_PROCESSES, logger
from .converter import worker_mp_context
from .dataset import (
    CHUNK_FIELDS, DEFAULT_CHUNK_MAX_CHARS, DOCUMENT_FIELDS, append_chunks_columnar, document_record,
    document_record_from_akn, load_json, parquet_schema, write_json,
)
from .frontmatter import MissingFrontmatterError, ParseError, read_frontmatter
from .gazzetta import normalize_gazzetta_xml

CONFIGS = ("normattiva", "gazzetta", "eurlex")
IDENTITY_FILE = "normattiva-identities.json"
SPLITS = ("documents", "chunks")
GAZZETTA_SERIES = ("sg", "s1", "s2", "s3")  # The two Serie Generale catalogs share sg.
EURLEX_TYPES = ("R", "L", "D", "T")
SOURCE_CONDITIONS = "SOURCE_CONDITIONS.md"
BATCH_TEXT_BYTES = 64 * 1024 * 1024
PARALLEL_XML_BATCH = 32
PARALLEL_XML_THRESHOLD = 32
ALL_FIELDS = DOCUMENT_FIELDS + CHUNK_FIELDS
INVALID_STAGE_EXIT_CODE = 3


class InvalidHfStage(ValueError):
    """The staged export failed verification before any upload was attempted."""


def hf_token() -> str:
    if token := os.getenv("HF_TOKEN", "").strip():
        return token
    if path := os.getenv("HF_TOKEN_FILE", "").strip():
        try:
            return Path(path).read_text(encoding="utf-8").strip()
        except (OSError, UnicodeError) as exc:
            raise ValueError(f"Cannot read HF_TOKEN_FILE ({type(exc).__name__})") from None
    return ""


def export_normattiva_identities(source: Path, destination: Path) -> None:
    identities = normattiva_identity_index(source)
    rows = sorted((code, day, urn) for (code, day), urns in identities.items() for urn in urns)
    write_json(destination / IDENTITY_FILE, rows)


def normattiva_identity_index(snapshot: Path) -> dict[tuple[str, str], set[str]]:
    """Index Normattiva acts by (codice_redazionale, data_pubblicazione) -> set of urn:nir."""
    identities: dict[tuple[str, str], set[str]] = {}
    reference = snapshot if snapshot.is_file() else snapshot / IDENTITY_FILE
    if reference.is_file() and reference.suffix == ".json":
        records = load_json(reference)
        if not isinstance(records, list):
            raise ValueError("Invalid Normattiva identity list")
        for row in records:
            if not isinstance(row, list) or len(row) != 3 or not all(isinstance(v, str) for v in row):
                raise ValueError("Invalid Normattiva identity")
            code, day, urn = row
            if code in ("", "null") or day in ("", "null") or not urn.startswith("urn:nir:"):
                raise ValueError("Invalid Normattiva identity")
            identities.setdefault((code, day), set()).add(urn)
        return identities
    sqlite_path = snapshot.resolve() / "corpus.sqlite"
    if sqlite_path.is_file():
        with closing(sqlite3.connect(sqlite_path.as_uri() + "?mode=ro", uri=True)) as db:
            columns = {row[1] for row in db.execute("PRAGMA table_info(documents)")}
            if {"urn", "codice_redazionale", "data_pubblicazione", "fonte"} <= columns:
                rows = db.execute(
                    """
                    SELECT urn, codice_redazionale, data_pubblicazione
                    FROM documents
                    WHERE fonte = 'Normattiva'
                      AND urn GLOB 'urn:nir:*'
                      AND codice_redazionale IS NOT NULL AND codice_redazionale NOT IN ('', 'null')
                      AND data_pubblicazione IS NOT NULL AND data_pubblicazione NOT IN ('', 'null')
                    """
                )
                for urn, code, pub_date in rows:
                    identities.setdefault((code, pub_date), set()).add(urn)
                return identities
    if not (snapshot / "atti").is_dir():
        raise ValueError("Normattiva reference snapshot must contain atti/")
    for path in sorted((snapshot / "atti").glob("*.md")):
        try:
            fm = read_frontmatter(path)
        except (MissingFrontmatterError, ParseError):
            continue
        urn = fm.get("urn")
        code = fm.get("codice_redazionale")
        pub_date = fm.get("data_pubblicazione")
        fonte = fm.get("fonte") or "Normattiva"
        if (
            urn and urn != "null" and urn.startswith("urn:nir:")
            and code and code != "null"
            and pub_date and pub_date != "null"
            and fonte == "Normattiva"
        ):
            identities.setdefault((code, pub_date), set()).add(urn)
    return identities


def _empty_columns() -> dict[str, list]:
    return {field: [] for field in ALL_FIELDS}


def _append_doc_columnar(doc_columns: dict[str, list], document: dict) -> int:
    for field in DOCUMENT_FIELDS:
        doc_columns[field].append(document.get(field))
    for field in CHUNK_FIELDS:
        doc_columns[field].append(None)
    return len(document["text"].encode("utf-8"))


def _stream_parallel_batches(
    worker_fn: Callable,
    batches: Iterable,
    *,
    workers: int,
    parallel_threshold: int = 2,
) -> Iterator:
    """Stream worker_fn(batch) in input order with bounded prefetch and no batch barriers."""
    if workers <= 1:
        for batch in batches:
            yield worker_fn(batch)
        return
    it = iter(batches)
    head: list = []
    for _ in range(parallel_threshold):
        try:
            head.append(next(it))
        except StopIteration:
            for batch in head:
                yield worker_fn(batch)
            return
    max_in_flight = max(workers * 4, parallel_threshold)
    in_flight: deque[Future] = deque()
    with ProcessPoolExecutor(max_workers=workers, mp_context=worker_mp_context()) as pool:
        for batch in head:
            in_flight.append(pool.submit(worker_fn, batch))
        while len(in_flight) < max_in_flight:
            try:
                in_flight.append(pool.submit(worker_fn, next(it)))
            except StopIteration:
                break
        while in_flight:
            future = in_flight.popleft()
            try:
                in_flight.append(pool.submit(worker_fn, next(it)))
            except StopIteration:
                pass
            yield future.result()


def _build_gazzetta_record(
    item: tuple[str, str, list[dict]],
) -> tuple[dict, str, str]:
    archive_str, urn, sources = item
    archive = Path(archive_str)
    for source in sources:
        xml = (archive / source["path"]).resolve()
        if not xml.is_relative_to(archive):
            raise ValueError(f"Gazzetta XML path escapes the archive for {urn}")
        try:
            content = xml.read_bytes()
        except FileNotFoundError:
            continue
        if hashlib.sha256(content).hexdigest() != source["xml_sha256"]:
            continue
        # Older archives can contain control bytes copied from the original HTML.
        root = parse_akn_xml(normalize_gazzetta_xml(content).decode("utf-8"))
        metadata = extract_frontmatter(root, "O")
        body, stats = body_to_markdown(root, RefContext({}, source["path"]))
        if metadata.urn != urn or metadata.fonte != "Gazzetta Ufficiale" or not stats.articles:
            raise ValueError(f"Gazzetta XML identity or text mismatch for {urn}")
        record = document_record_from_akn(
            source["path"], metadata, body, collections=[source["series"]],
            text_complete=source.get("text_complete"),
        )
        return record, source.get("code", ""), source.get("publication_date", "")
    raise ValueError(f"No Gazzetta XML matches the archived checksum for {urn}")


def _build_eurlex_record(item: tuple[str, str]) -> dict:
    archive_str, raw_record = item
    archive = Path(archive_str)
    source = json.loads(raw_record)
    urn = source["urn"]
    xml = (archive / source["path"]).resolve()
    if not xml.is_relative_to(archive):
        raise ValueError(f"EUR-Lex XML path escapes the archive for {urn}")
    try:
        content = xml.read_bytes()
    except FileNotFoundError as exc:
        raise ValueError(f"Missing EUR-Lex XML for {urn}") from exc
    if hashlib.sha256(content).hexdigest() != source["xml_sha256"]:
        raise ValueError(f"EUR-Lex XML checksum mismatch for {urn}")
    source_format = source.get("source_format") or "O"
    root = parse_akn_xml(content.decode("utf-8"))
    metadata = extract_frontmatter(root, source_format)
    body, stats = body_to_markdown(root, RefContext({}, source["path"]))
    if metadata.urn != urn or metadata.fonte != "EUR-Lex" or not stats.articles:
        raise ValueError(f"EUR-Lex XML identity or text mismatch for {urn}")
    return document_record_from_akn(
        source["path"], metadata, body, collections=[source["doc_type"]],
        covered_by_normattiva=False,
        text_complete=True,
    )


def _build_gazzetta_columnar_batch(
    args: tuple[str, list[tuple[str, list[dict]]], int],
) -> tuple[dict[str, list], dict[str, list], int, int, int, int, int, list[tuple[str, str, int]]]:
    archive_str, items, max_chars = args
    doc_columns = _empty_columns()
    chunk_columns = _empty_columns()
    doc_bytes = chunk_bytes = doc_count = chunk_count = known_start = 0
    reconciliation_rows: list[tuple[str, str, int]] = []
    for urn, sources in items:
        record, code, pub_date = _build_gazzetta_record((archive_str, urn, sources))
        doc_bytes += _append_doc_columnar(doc_columns, record)
        doc_count += 1
        c_count, k_count, c_bytes = append_chunks_columnar(chunk_columns, record, max_chars)
        chunk_count += c_count
        known_start += k_count
        chunk_bytes += c_bytes
        reconciliation_rows.append((code, pub_date, c_count))
    return (
        doc_columns, chunk_columns, doc_bytes, chunk_bytes,
        doc_count, chunk_count, known_start, reconciliation_rows,
    )


def _build_eurlex_columnar_batch(
    args: tuple[str, list[str], int],
) -> tuple[dict[str, list], dict[str, list], int, int, int, int, int]:
    archive_str, raw_records, max_chars = args
    doc_columns = _empty_columns()
    chunk_columns = _empty_columns()
    doc_bytes = chunk_bytes = doc_count = chunk_count = known_start = 0
    for raw_record in raw_records:
        record = _build_eurlex_record((archive_str, raw_record))
        doc_bytes += _append_doc_columnar(doc_columns, record)
        doc_count += 1
        c_count, k_count, c_bytes = append_chunks_columnar(chunk_columns, record, max_chars)
        chunk_count += c_count
        known_start += k_count
        chunk_bytes += c_bytes
    return (
        doc_columns, chunk_columns, doc_bytes, chunk_bytes,
        doc_count, chunk_count, known_start,
    )


def _build_normattiva_columnar_batch(
    args: tuple[str, list[str], int],
) -> tuple[
    dict[str, list], dict[str, list], int, int, int, int, int,
    list[tuple[str, str, str, str | None, str | None, int, int, int]],
]:
    snapshot_str, rel_paths, max_chars = args
    snapshot = Path(snapshot_str)
    doc_columns = _empty_columns()
    chunk_columns = _empty_columns()
    doc_bytes = chunk_bytes = doc_count = chunk_count = known_start = 0
    meta_rows: list[tuple[str, str, str, str | None, str | None, int, int, int]] = []
    for rel_posix in rel_paths:
        raw = (snapshot / rel_posix).read_text(encoding="utf-8")
        record = document_record(rel_posix, raw)
        body_bytes = record["text"].encode("utf-8")
        body_hash = hashlib.sha256(body_bytes).hexdigest()
        for field in DOCUMENT_FIELDS:
            doc_columns[field].append(record.get(field))
        for field in CHUNK_FIELDS:
            doc_columns[field].append(None)
        doc_bytes += len(body_bytes)
        doc_count += 1
        c_count, k_count, c_bytes = append_chunks_columnar(chunk_columns, record, max_chars)
        chunk_count += c_count
        known_start += k_count
        chunk_bytes += c_bytes
        meta_rows.append((
            record["urn"],
            body_hash,
            record["fonte"],
            record.get("codice_redazionale"),
            record.get("data_pubblicazione"),
            c_count,
            k_count,
            c_bytes,
        ))
    return (
        doc_columns, chunk_columns, doc_bytes, chunk_bytes,
        doc_count, chunk_count, known_start, meta_rows,
    )


def _build_gazzetta_record_batch(
    items: list[tuple[str, str, list[dict]]],
) -> list[tuple[dict, str, str]]:
    return [_build_gazzetta_record(item) for item in items]


def _build_eurlex_record_batch(items: list[tuple[str, str]]) -> list[dict]:
    return [_build_eurlex_record(item) for item in items]


def _apply_gazzetta_reconciliation(
    record: dict,
    code: str,
    publication_date: str,
    normattiva_identities: dict[tuple[str, str], set[str]] | None,
    reconciliation_stats: dict[str, int] | None,
) -> dict:
    if not normattiva_identities:
        return record
    matches = normattiva_identities.get((code, publication_date), set())
    if len(matches) == 1:
        record["canonical_urn"] = next(iter(matches))
        record["covered_by_normattiva"] = True
        if reconciliation_stats is not None:
            reconciliation_stats["covered_by_normattiva"] += 1
    elif len(matches) > 1:
        record["covered_by_normattiva"] = True
        if reconciliation_stats is not None:
            reconciliation_stats["covered_by_normattiva"] += 1
            reconciliation_stats["ambiguous_matches"] += 1
    else:
        record["covered_by_normattiva"] = False
        if reconciliation_stats is not None:
            reconciliation_stats["gazzetta_only"] += 1
    return record


def _gazzetta_query(db: sqlite3.Connection) -> str:
    columns = {row[1] for row in db.execute("PRAGMA table_info(acts)")}
    if {"series", "articles", "urn"} <= columns and db.execute("""
        SELECT 1 FROM acts WHERE status='complete'
          AND (series IS NULL OR series='' OR articles IS NULL OR urn IS NULL OR urn='')
        LIMIT 1
    """).fetchone() is None:
        return """
            SELECT record FROM acts
            WHERE status='complete' AND series IN (?, ?, ?, ?) AND articles > 0
            ORDER BY urn, url
        """
    return """
        SELECT record FROM acts
        WHERE status='complete'
          AND json_extract(record, '$.series') IN (?, ?, ?, ?)
          AND json_extract(record, '$.articles') > 0
        ORDER BY json_extract(record, '$.urn'), url
    """


def gazzetta_records(
    archive: Path,
    *,
    normattiva_identities: dict[tuple[str, str], set[str]] | None = None,
    reconciliation_stats: dict[str, int] | None = None,
) -> Iterator[dict]:
    archive = archive.resolve()
    archive_str = str(archive)
    database = (archive / "archive.sqlite").as_uri() + "?mode=ro"
    reconcile_identities = normattiva_identities if normattiva_identities else None
    with closing(sqlite3.connect(database, uri=True)) as db:
        rows = db.execute(_gazzetta_query(db), GAZZETTA_SERIES)
        grouped = (
            (archive_str, urn, list(sources))
            for urn, sources in groupby((json.loads(row[0]) for row in rows), lambda act: act["urn"])
        )
        batches = (list(chunk) for chunk in batched(grouped, PARALLEL_XML_BATCH))
        for built in _stream_parallel_batches(
            _build_gazzetta_record_batch, batches, workers=max(1, WORKER_PROCESSES)
        ):
            for record, code, pub_date in built:
                yield _apply_gazzetta_reconciliation(
                    record, code, pub_date, reconcile_identities, reconciliation_stats
                )


def eurlex_records(archive: Path) -> Iterator[dict]:
    archive = archive.resolve()
    archive_str = str(archive)
    database = (archive / "archive.sqlite").as_uri() + "?mode=ro"
    with closing(sqlite3.connect(database, uri=True)) as db:
        rows = db.execute(
            """
            SELECT record FROM acts
            WHERE status='complete' AND doc_type IN (?, ?, ?, ?)
            ORDER BY celex
            """,
            EURLEX_TYPES,
        )
        items = ((archive_str, raw_record) for (raw_record,) in rows)
        batches = (list(chunk) for chunk in batched(items, PARALLEL_XML_BATCH))
        for built in _stream_parallel_batches(
            _build_eurlex_record_batch, batches, workers=max(1, WORKER_PROCESSES)
        ):
            yield from built


def _gazzetta_columnar_batches(
    archive: Path,
    max_chars: int,
    *,
    normattiva_identities: dict[tuple[str, str], set[str]] | None = None,
    reconciliation_stats: dict[str, int] | None = None,
) -> Iterator[tuple[dict[str, list], dict[str, list], int, int, int, int, int]]:
    archive = archive.resolve()
    archive_str = str(archive)
    database = (archive / "archive.sqlite").as_uri() + "?mode=ro"
    reconcile_identities = normattiva_identities if normattiva_identities else None
    with closing(sqlite3.connect(database, uri=True)) as db:
        rows = db.execute(_gazzetta_query(db), GAZZETTA_SERIES)
        grouped = (
            (urn, list(sources))
            for urn, sources in groupby((json.loads(row[0]) for row in rows), lambda act: act["urn"])
        )
        batches = (
            (archive_str, list(chunk), max_chars)
            for chunk in batched(grouped, PARALLEL_XML_BATCH)
        )
        for (
            doc_columns, chunk_columns, doc_bytes, chunk_bytes,
            doc_count, chunk_count, known_start, reconciliation_rows,
        ) in _stream_parallel_batches(
            _build_gazzetta_columnar_batch, batches, workers=max(1, WORKER_PROCESSES)
        ):
            if reconcile_identities is not None:
                doc_canon = doc_columns["canonical_urn"]
                doc_cov = doc_columns["covered_by_normattiva"]
                chunk_canon = chunk_columns["canonical_urn"]
                chunk_cov = chunk_columns["covered_by_normattiva"]
                chunk_offset = 0
                for doc_idx, (code, pub_date, c_count) in enumerate(reconciliation_rows):
                    matches = reconcile_identities.get((code, pub_date), set())
                    if len(matches) == 1:
                        canonical = next(iter(matches))
                        doc_canon[doc_idx] = canonical
                        doc_cov[doc_idx] = True
                        if c_count:
                            chunk_canon[chunk_offset:chunk_offset + c_count] = [canonical] * c_count
                            chunk_cov[chunk_offset:chunk_offset + c_count] = [True] * c_count
                        if reconciliation_stats is not None:
                            reconciliation_stats["covered_by_normattiva"] += 1
                    elif len(matches) > 1:
                        doc_cov[doc_idx] = True
                        if c_count:
                            chunk_cov[chunk_offset:chunk_offset + c_count] = [True] * c_count
                        if reconciliation_stats is not None:
                            reconciliation_stats["covered_by_normattiva"] += 1
                            reconciliation_stats["ambiguous_matches"] += 1
                    else:
                        doc_cov[doc_idx] = False
                        if c_count:
                            chunk_cov[chunk_offset:chunk_offset + c_count] = [False] * c_count
                        if reconciliation_stats is not None:
                            reconciliation_stats["gazzetta_only"] += 1
                    chunk_offset += c_count
            yield (
                doc_columns, chunk_columns, doc_bytes, chunk_bytes,
                doc_count, chunk_count, known_start,
            )


def _eurlex_columnar_batches(
    archive: Path, max_chars: int
) -> Iterator[tuple[dict[str, list], dict[str, list], int, int, int, int, int]]:
    archive = archive.resolve()
    archive_str = str(archive)
    database = (archive / "archive.sqlite").as_uri() + "?mode=ro"
    with closing(sqlite3.connect(database, uri=True)) as db:
        rows = db.execute(
            """
            SELECT record FROM acts
            WHERE status='complete' AND doc_type IN (?, ?, ?, ?)
            ORDER BY celex
            """,
            EURLEX_TYPES,
        )
        raw_records = (raw_record for (raw_record,) in rows)
        batches = (
            (archive_str, list(chunk), max_chars)
            for chunk in batched(raw_records, PARALLEL_XML_BATCH)
        )
        yield from _stream_parallel_batches(
            _build_eurlex_columnar_batch, batches, workers=max(1, WORKER_PROCESSES)
        )


def _normattiva_columnar_batches(
    snapshot: Path,
    max_chars: int,
    *,
    normattiva_identities: dict[tuple[str, str], set[str]] | None = None,
) -> Iterator[tuple[dict[str, list], dict[str, list], int, int, int, int, int]]:
    manifest = load_json(snapshot / "manifest.json", {})
    coverage_date = manifest.get("coverage_date")
    memberships: dict[str, list[str]] = {}
    for path in sorted((snapshot / "collections").glob("*.json")):
        collection = load_json(path)
        for urn in collection["urns"]:
            memberships.setdefault(urn, []).append(collection["name"])
    fallbacks = manifest.get("fallbacks", [])
    preserved = {row["urn"]: row.get("reason") for row in fallbacks if row.get("urn")}
    frozen = {row["collection"] for row in fallbacks if not row.get("urn")}
    aliases = load_json(snapshot / "source-aliases.json", {})
    gazzetta_meta = {
        s["urn"]: s.get("text_complete")
        for s in load_json(snapshot / "gazzetta-provenance.json", {}).get("acts", {}).values()
    }
    rel_paths = [f"atti/{path.name}" for path in sorted((snapshot / "atti").glob("*.md"))]
    snapshot_str = str(snapshot)
    batches = (
        (snapshot_str, list(chunk), max_chars)
        for chunk in batched(rel_paths, PARALLEL_XML_BATCH * 2)
    )
    seen: dict[str, str] = {}
    for (
        doc_columns, chunk_columns, doc_bytes, chunk_bytes,
        doc_count, chunk_count, known_start, meta_rows,
    ) in _stream_parallel_batches(
        _build_normattiva_columnar_batch, batches, workers=max(1, WORKER_PROCESSES)
    ):
        dup_indices: list[int] = []
        doc_canon = doc_columns["canonical_urn"]
        doc_cov = doc_columns["covered_by_normattiva"]
        doc_tc = doc_columns["text_complete"]
        doc_cols = doc_columns["collections"]
        doc_snap = doc_columns["snapshot_date"]
        doc_pres = doc_columns["preserved"]
        doc_reas = doc_columns["preservation_reason"]

        chunk_canon = chunk_columns["canonical_urn"]
        chunk_cov = chunk_columns["covered_by_normattiva"]
        chunk_tc = chunk_columns["text_complete"]
        chunk_cols = chunk_columns["collections"]
        chunk_snap = chunk_columns["snapshot_date"]
        chunk_pres = chunk_columns["preserved"]
        chunk_reas = chunk_columns["preservation_reason"]

        chunk_offset = 0
        for doc_idx, (urn, body_hash, fonte, code, pub_date, c_count, _k_count, _c_bytes) in enumerate(meta_rows):
            if urn in seen:
                if body_hash != seen[urn]:
                    raise ValueError(f"conflicting representations for the same document identity: {urn}")
                dup_indices.append(doc_idx)
                chunk_offset += c_count
                continue
            seen[urn] = body_hash
            if (
                normattiva_identities is not None
                and fonte == "Normattiva"
                and urn.startswith("urn:nir:")
                and code
                and pub_date
            ):
                normattiva_identities.setdefault((code, pub_date), set()).add(urn)
            collections = memberships.get(urn, [])
            is_preserved = urn in preserved
            reason = preserved.get(urn)
            if not is_preserved and not frozen.isdisjoint(collections):
                is_preserved = True
                reason = "collection fallback"
            covered: bool | None = True if fonte == "Normattiva" else None
            canonical = aliases.get(urn, urn)
            text_complete = gazzetta_meta.get(urn)

            doc_canon[doc_idx] = canonical
            doc_cov[doc_idx] = covered
            doc_tc[doc_idx] = text_complete
            doc_cols[doc_idx] = collections
            doc_snap[doc_idx] = coverage_date
            doc_pres[doc_idx] = is_preserved
            doc_reas[doc_idx] = reason

            if c_count:
                end = chunk_offset + c_count
                chunk_canon[chunk_offset:end] = [canonical] * c_count
                chunk_cov[chunk_offset:end] = [covered] * c_count
                chunk_tc[chunk_offset:end] = [text_complete] * c_count
                chunk_cols[chunk_offset:end] = [collections] * c_count
                chunk_snap[chunk_offset:end] = [coverage_date] * c_count
                chunk_pres[chunk_offset:end] = [is_preserved] * c_count
                chunk_reas[chunk_offset:end] = [reason] * c_count
            chunk_offset += c_count

        if dup_indices:
            dup_set = set(dup_indices)
            keep_doc = [i for i in range(doc_count) if i not in dup_set]
            keep_chunk: list[int] = []
            offset = 0
            new_known = 0
            new_chunk_bytes = 0
            for idx, row in enumerate(meta_rows):
                c_count, k_count, c_bytes = row[5], row[6], row[7]
                if idx not in dup_set:
                    keep_chunk.extend(range(offset, offset + c_count))
                    new_known += k_count
                    new_chunk_bytes += c_bytes
                offset += c_count
            for field in ALL_FIELDS:
                doc_columns[field] = [doc_columns[field][i] for i in keep_doc]
                chunk_columns[field] = [chunk_columns[field][i] for i in keep_chunk]
            doc_count = len(keep_doc)
            chunk_count = len(keep_chunk)
            known_start = new_known
            chunk_bytes = new_chunk_bytes
            doc_bytes = sum(len(t.encode("utf-8")) for t in doc_columns["text"])

        if doc_count:
            yield (
                doc_columns, chunk_columns, doc_bytes, chunk_bytes,
                doc_count, chunk_count, known_start,
            )


def _verify_parquet(destination: Path, counts: dict) -> None:
    import pyarrow.parquet as pq

    schema = parquet_schema(DOCUMENT_FIELDS + CHUNK_FIELDS)
    for split in SPLITS:
        count = counts.get(split)
        path = destination / f"{split}.parquet"
        with pq.ParquetFile(path) as parquet:
            if (type(count) is not int or count < 1
                    or parquet.metadata.num_rows != count or parquet.schema_arrow != schema):
                raise ValueError(f"Empty or invalid Parquet export: {destination.name}/{path.name}")


def _write_config_columnar(
    destination: Path,
    batches: Iterator[tuple[dict[str, list], dict[str, list], int, int, int, int, int]],
    provenance: dict,
    max_chars: int,
) -> dict:
    import pyarrow as pa
    import pyarrow.parquet as pq

    pa.set_cpu_count(WORKER_PROCESSES)
    destination.mkdir()
    schema = parquet_schema(ALL_FIELDS)
    doc_path = destination / "documents.parquet"
    chunk_path = destination / "chunks.parquet"
    doc_columns = _empty_columns()
    chunk_columns = _empty_columns()
    doc_batch_len = chunk_batch_len = 0
    doc_bytes = chunk_bytes = 0
    doc_count = chunk_count = known_start = 0
    writer_options = {"compression": "zstd", "compression_level": 3}

    doc_pending: Future[None] | None = None
    chunk_pending: Future[None] | None = None

    def write_table(writer: pq.ParquetWriter, cols: dict[str, list]) -> None:
        writer.write_table(pa.Table.from_pydict(cols, schema=schema))

    with (
        pq.ParquetWriter(doc_path, schema, **writer_options) as doc_writer,
        pq.ParquetWriter(chunk_path, schema, **writer_options) as chunk_writer,
        ThreadPoolExecutor(max_workers=1) as doc_pool,
        ThreadPoolExecutor(max_workers=1) as chunk_pool,
    ):
        def flush_docs(*, wait: bool = False) -> None:
            nonlocal doc_columns, doc_batch_len, doc_bytes, doc_pending
            if doc_pending is not None:
                pending, doc_pending = doc_pending, None
                pending.result()
            if not doc_batch_len:
                return
            batch_cols = doc_columns
            doc_columns = _empty_columns()
            doc_batch_len = 0
            doc_bytes = 0
            if wait:
                write_table(doc_writer, batch_cols)
            else:
                doc_pending = doc_pool.submit(write_table, doc_writer, batch_cols)

        def flush_chunks(*, wait: bool = False) -> None:
            nonlocal chunk_columns, chunk_batch_len, chunk_bytes, chunk_pending
            if chunk_pending is not None:
                pending, chunk_pending = chunk_pending, None
                pending.result()
            if not chunk_batch_len:
                return
            batch_cols = chunk_columns
            chunk_columns = _empty_columns()
            chunk_batch_len = 0
            chunk_bytes = 0
            if wait:
                write_table(chunk_writer, batch_cols)
            else:
                chunk_pending = chunk_pool.submit(write_table, chunk_writer, batch_cols)

        try:
            for sub_docs, sub_chunks, d_bytes, c_bytes, d_count, c_count, k_count in batches:
                if d_count:
                    if doc_batch_len and (
                        doc_batch_len + d_count > 2048 or doc_bytes + d_bytes > BATCH_TEXT_BYTES
                    ):
                        flush_docs()
                    for field in ALL_FIELDS:
                        doc_columns[field].extend(sub_docs[field])
                    doc_batch_len += d_count
                    doc_bytes += d_bytes
                    doc_count += d_count
                    if doc_batch_len >= 2048 or doc_bytes >= BATCH_TEXT_BYTES:
                        flush_docs()
                if c_count:
                    if chunk_batch_len and (
                        chunk_batch_len + c_count > 8192 or chunk_bytes + c_bytes > BATCH_TEXT_BYTES
                    ):
                        flush_chunks()
                    for field in ALL_FIELDS:
                        chunk_columns[field].extend(sub_chunks[field])
                    chunk_batch_len += c_count
                    chunk_bytes += c_bytes
                    chunk_count += c_count
                    known_start += k_count
                    if chunk_batch_len >= 8192 or chunk_bytes >= BATCH_TEXT_BYTES:
                        flush_chunks()
            flush_docs(wait=True)
            flush_chunks(wait=True)
        except BaseException:
            for pending in (doc_pending, chunk_pending):
                if pending is not None:
                    try:
                        pending.result()
                    except BaseException:
                        pass
            raise

    result = {
        "schema_version": 1, "documents": doc_count, "chunks": chunk_count,
        "max_chars": max_chars, "passages_with_known_start": known_start,
        "passages_with_unknown_start": chunk_count - known_start,
        "source_conditions": f"../{SOURCE_CONDITIONS}", "provenance": provenance,
    }
    _verify_parquet(destination, result)
    write_json(destination / "dataset.json", result)
    return result


def _write_config(
    destination: Path, documents: Iterator[dict], provenance: dict, max_chars: int
) -> dict:
    def single_doc_batches() -> Iterator[tuple[dict[str, list], dict[str, list], int, int, int, int, int]]:
        for document in documents:
            doc_columns = _empty_columns()
            chunk_columns = _empty_columns()
            d_bytes = _append_doc_columnar(doc_columns, document)
            c_count, k_count, c_bytes = append_chunks_columnar(chunk_columns, document, max_chars)
            yield doc_columns, chunk_columns, d_bytes, c_bytes, 1, c_count, k_count

    return _write_config_columnar(destination, single_doc_batches(), provenance, max_chars)


def _eurlex_types(directory: Path) -> list[str]:
    import pyarrow.parquet as pq

    seen = set()
    with pq.ParquetFile(directory / "documents.parquet") as documents:
        for batch in documents.iter_batches(columns=["collections"]):
            for types in batch.column(0).to_pylist():
                if not types or len(types) != 1 or types[0] not in EURLEX_TYPES:
                    raise ValueError("Invalid EUR-Lex document type")
                seen.add(types[0])
    return [code for code in EURLEX_TYPES if code in seen]


def _declared_eurlex_types(metadata: dict) -> list[str]:
    provenance = metadata.get("provenance") if isinstance(metadata, dict) else None
    codes = provenance.get("doc_types") if isinstance(provenance, dict) else None
    if not codes or not isinstance(codes, list) or any(code not in EURLEX_TYPES for code in codes):
        raise ValueError("Invalid EUR-Lex document types")
    return codes


def _card(
    configs: set[str], repo_id: str | None = "casungo/italia-corpus",
    *, eurlex_types: list[str] | None = None,
) -> str:
    # None reproduces the previous card only for checking pending exports.
    if repo_id is None:
        license_name = "Normattiva and Gazzetta Ufficiale source conditions"
        link = SOURCE_CONDITIONS
    else:
        license_name = "italia-corpus-source-conditions"
        link = f"https://huggingface.co/datasets/{repo_id}/blob/main/{SOURCE_CONDITIONS}"
    lines = ["---", "language:", "- it", "license: other",
             f"license_name: {license_name}", f"license_link: {link}", "configs:"]
    for config in CONFIGS:
        if config not in configs:
            continue
        lines += [f"- config_name: {config}", "  data_files:"]
        for split in SPLITS:
            lines += [f"  - split: {split}", f"    path: {config}/{split}.parquet"]
    lines += ["---", "", "# Italia Corpus", "", "## Sources and coverage", ""]
    if "normattiva" in configs:
        lines += [
            "- `normattiva` contains canonical acts from the "
            "[Italia Corpus Git snapshot](https://github.com/casungo/italia-corpus), including "
            "required supplemental acts. Its [manifest summary](normattiva/dataset.json) "
            "records the snapshot date and manifest checksum. The `preserved` flag identifies "
            "acts carried forward from earlier snapshots.",
        ]
    if "gazzetta" in configs:
        lines += [
            "- `gazzetta` contains original act texts from the numbered Serie Generale search "
            "and the textual catalogs for Serie Generale, Corte costituzionale and Regioni "
            "(Unione europea issues on Gazzetta Ufficiale are graphical-only; EU legislation "
            "is in the `eurlex` config). The [manifest summary](gazzetta/dataset.json) describes "
            "the export. Rows reflect acts available in the archive and can have incomplete text. "
            "When reconciled against a Normattiva snapshot, `covered_by_normattiva` flags overlap "
            "and `canonical_urn` links unique `(codice_redazionale, data_pubblicazione)` matches "
            "to their `urn:nir:` act. The archive and snapshot can be updated independently.",
        ]
    if "eurlex" in configs:
        names = {"R": "Regulations", "L": "Directives", "D": "Decisions", "T": "Treaties"}
        if not eurlex_types:
            raise ValueError("Missing EUR-Lex document types")
        coverage = ", ".join(f"{names[code]} `{code}`" for code in eurlex_types)
        lines += [
            f"- `eurlex` contains in-force EU secondary legislation ({coverage}) "
            "in Italian from EUR-Lex CELLAR, preferring the latest "
            "consolidated version (`fonte_versione: vigente`) with fallback to the original "
            "Official Journal text (`originale`). Its [manifest summary](eurlex/dataset.json) "
            "describes the export.",
        ]
    return "\n".join(lines) + """

## Schema

- `documents` has one record per act, keyed by `urn`, with Markdown in `text`.
- `chunks` has bounded text passages. `document_urn` links to the act, and `id`,
  `anchor`, `version` and `part` identify the passage. Passage-specific fields are
  null in `documents`.
- `fonte`, `fonte_url`, `acquisito_il`, `canonical_urn`, `covered_by_normattiva` and
  checksums record provenance and overlap across sources. In the Gazzetta config,
  `collections` identifies the series and `text_complete` tracks extraction.
- `valid_from` and `valid_to` are ISO dates where the source supports them. Consult
  `temporal_known` before using a passage for point-in-time queries.

## Source conditions

This freely available dataset reproduces non-authentic electronic texts from Normattiva,
Gazzetta Ufficiale and EUR-Lex. It is an unofficial informational transformation. The
printed Official Journal / Gazzetta Ufficiale prevails in case of discrepancies. Preserve
attribution and this notice when redistributing the data. See
[source conditions](SOURCE_CONDITIONS.md).
The project's MIT code license is separate from the conditions of the legal texts.
"""


def _stage_normattiva_from_artifacts(
    destination: Path,
    artifacts_dir: Path,
    max_chars: int,
    *,
    normattiva_identities: dict[tuple[str, str], set[str]] | None = None,
) -> dict | None:
    """Reuse Parquet files already built by build_artifacts without rereading Markdown."""
    if max_chars != DEFAULT_CHUNK_MAX_CHARS:
        return None
    corpus_pq = artifacts_dir / "corpus.parquet"
    chunks_pq = artifacts_dir / "chunks.parquet"
    manifest_path = artifacts_dir / "manifest.json"
    if not (corpus_pq.is_file() and chunks_pq.is_file() and manifest_path.is_file()):
        return None
    import pyarrow as pa
    import pyarrow.parquet as pq

    target_schema = parquet_schema(ALL_FIELDS)
    with pq.ParquetFile(chunks_pq) as chunk_file:
        if chunk_file.schema_arrow != target_schema:
            return None
        chunk_count = chunk_file.metadata.num_rows
        known_start = 0
        for batch in chunk_file.iter_batches(columns=["valid_from"]):
            col = batch.column(0)
            known_start += len(col) - col.null_count
    with pq.ParquetFile(corpus_pq) as doc_file:
        if not set(DOCUMENT_FIELDS) <= set(doc_file.schema_arrow.names):
            return None
        doc_count = doc_file.metadata.num_rows
        if doc_count < 1 or chunk_count < 1:
            return None
        destination.mkdir()
        doc_out = destination / "documents.parquet"
        chunk_out = destination / "chunks.parquet"
        try:
            os.link(chunks_pq, chunk_out)
        except OSError:
            shutil.copy2(chunks_pq, chunk_out)
        null_chunk_fields = {
            field.name: field.type for field in target_schema if field.name in CHUNK_FIELDS
        }
        with pq.ParquetWriter(
            doc_out, target_schema, compression="zstd", compression_level=3,
        ) as writer:
            for batch in doc_file.iter_batches(batch_size=4096):
                table = pa.Table.from_batches([batch])
                if normattiva_identities is not None:
                    urns = table.column("urn").to_pylist()
                    fontes = table.column("fonte").to_pylist()
                    codes = table.column("codice_redazionale").to_pylist()
                    pubs = table.column("data_pubblicazione").to_pylist()
                    for urn, fonte, code, pub_date in zip(urns, fontes, codes, pubs, strict=True):
                        if fonte == "Normattiva" and urn and urn.startswith("urn:nir:") and code and pub_date:
                            normattiva_identities.setdefault((code, pub_date), set()).add(urn)
                n_rows = table.num_rows
                arrays = []
                for field in target_schema:
                    if field.name in null_chunk_fields:
                        arrays.append(pa.nulls(n_rows, type=field.type))
                    else:
                        arrays.append(table.column(field.name))
                writer.write_table(pa.Table.from_arrays(arrays, schema=target_schema))
    manifest = load_json(manifest_path, {})
    result = {
        "schema_version": 1,
        "documents": doc_count,
        "chunks": chunk_count,
        "max_chars": max_chars,
        "passages_with_known_start": known_start,
        "passages_with_unknown_start": chunk_count - known_start,
        "source_conditions": f"../{SOURCE_CONDITIONS}",
        "provenance": {
            "source": "Normattiva snapshot",
            "snapshot_date": manifest.get("coverage_date"),
            "manifest_sha256": hashlib.sha256(manifest_path.read_bytes()).hexdigest(),
        },
    }
    _verify_parquet(destination, result)
    write_json(destination / "dataset.json", result)
    return result


def stage_hf(
    destination: Path,
    *,
    snapshot: Path | None = None,
    normattiva_artifacts: Path | None = None,
    gazzetta_archive: Path | None = None,
    eurlex_archive: Path | None = None,
    normattiva_reference: Path | None = None,
    max_chars: int = DEFAULT_CHUNK_MAX_CHARS,
) -> dict:
    if (
        snapshot is None
        and normattiva_artifacts is None
        and gazzetta_archive is None
        and eurlex_archive is None
    ):
        raise ValueError("Provide --normattiva, --normattiva-artifacts, --gazzetta, or --eurlex")
    if max_chars < 100:
        raise ValueError("max_chars must be at least 100")
    if destination.is_symlink() or (destination.exists() and (
        not destination.is_dir() or any(destination.iterdir())
    )):
        raise ValueError("Hugging Face staging destination must be empty or absent")
    destination.parent.mkdir(parents=True, exist_ok=True)
    configs: dict[str, dict] = {}
    normattiva_identities: dict[tuple[str, str], set[str]] = {}
    with TemporaryDirectory(prefix=".hf-stage-", dir=destination.parent) as temporary:
        stage = Path(temporary)
        reused_artifacts = None
        if normattiva_artifacts is not None:
            reused_artifacts = _stage_normattiva_from_artifacts(
                stage / "normattiva",
                normattiva_artifacts,
                max_chars,
                normattiva_identities=normattiva_identities if gazzetta_archive is not None else None,
            )
            if reused_artifacts is not None:
                configs["normattiva"] = reused_artifacts
            elif snapshot is None:
                raise ValueError(
                    f"Cannot reuse Normattiva artifacts from {normattiva_artifacts}"
                )
        if reused_artifacts is None and snapshot is not None:
            if not (snapshot / "atti").is_dir():
                raise ValueError("snapshot must contain atti/")
            manifest_path = snapshot / "manifest.json"
            manifest = load_json(manifest_path, {})
            configs["normattiva"] = _write_config_columnar(
                stage / "normattiva",
                _normattiva_columnar_batches(
                    snapshot, max_chars,
                    normattiva_identities=normattiva_identities if gazzetta_archive is not None else None,
                ),
                {"source": "Normattiva snapshot", "snapshot_date": manifest.get("coverage_date"),
                 "manifest_sha256": hashlib.sha256(manifest_path.read_bytes()).hexdigest()
                 if manifest_path.is_file() else None},
                max_chars,
            )
        if gazzetta_archive is not None:
            if not normattiva_identities and normattiva_reference is not None:
                normattiva_identities = normattiva_identity_index(normattiva_reference)
            reconciled = bool(normattiva_identities)
            reconciliation_stats = {
                "covered_by_normattiva": 0, "gazzetta_only": 0, "ambiguous_matches": 0,
            }
            provenance: dict[str, object] = {
                "source": "Gazzetta Ufficiale text archive",
                "series": list(GAZZETTA_SERIES),
                "reconciled_against_normattiva": reconciled,
            }
            configs["gazzetta"] = _write_config_columnar(
                stage / "gazzetta",
                _gazzetta_columnar_batches(
                    gazzetta_archive,
                    max_chars,
                    normattiva_identities=normattiva_identities if reconciled else None,
                    reconciliation_stats=reconciliation_stats if reconciled else None,
                ),
                provenance,
                max_chars,
            )
            if reconciled:
                provenance.update(reconciliation_stats)
                write_json(stage / "gazzetta" / "dataset.json", configs["gazzetta"])
        eurlex_types = []
        if eurlex_archive is not None:
            configs["eurlex"] = _write_config_columnar(
                stage / "eurlex", _eurlex_columnar_batches(eurlex_archive, max_chars),
                {"source": "EUR-Lex CELLAR Italian secondary legislation"},
                max_chars,
            )
            eurlex_types = _eurlex_types(stage / "eurlex")
            configs["eurlex"]["provenance"]["doc_types"] = eurlex_types
            write_json(stage / "eurlex" / "dataset.json", configs["eurlex"])
        (stage / SOURCE_CONDITIONS).write_bytes(SOURCE_CONDITIONS_BYTES)
        (stage / "README.md").write_text(
            _card(set(configs), eurlex_types=eurlex_types), encoding="utf-8"
        )
        if destination.is_dir():
            destination.rmdir()
        stage.rename(destination)
    return configs


def _config_files(config: str) -> list[str]:
    return [f"{config}/{split}.parquet" for split in SPLITS] + [f"{config}/dataset.json"]


def _verify_stage(destination: Path) -> dict[str, dict]:
    try:
        configs = {}
        for config in CONFIGS:
            config_dir = destination / config
            if config_dir.is_dir():
                metadata = load_json(config_dir / "dataset.json")
                if not isinstance(metadata, dict) or metadata.get("schema_version") != 1:
                    raise ValueError(f"Invalid dataset metadata for {config}")
                _verify_parquet(config_dir, metadata)
                configs[config] = metadata
        card = (destination / "README.md").read_text(encoding="utf-8")
        declared = None
        if "eurlex" in configs:
            declared = _declared_eurlex_types(configs["eurlex"])
            actual = _eurlex_types(destination / "eurlex")
            # Older stages declared every supported type. Correct only the upload copy.
            if declared not in (actual, list(EURLEX_TYPES)):
                raise ValueError("Invalid staged EUR-Lex document types")
            configs["eurlex"]["provenance"]["doc_types"] = actual
        if not configs or card not in (
            _card(set(configs), eurlex_types=declared),
            _card(set(configs), None, eurlex_types=declared),
        ):
            raise ValueError("Missing or invalid staged dataset card")
        if (destination / SOURCE_CONDITIONS).read_bytes() != SOURCE_CONDITIONS_BYTES:
            raise ValueError("Invalid staged source conditions")
        return configs
    except (OSError, ValueError) as exc:
        raise InvalidHfStage(f"Invalid Hugging Face stage: {exc}") from None


def _upload(destination: Path, configs: dict[str, dict], repo_id: str, token: str) -> str:
    try:
        from huggingface_hub import CommitOperationAdd, HfApi
        from huggingface_hub.errors import HfHubHTTPError, RepositoryNotFoundError
    except ImportError:
        raise ValueError("Install the Hugging Face extra: pip install 'italia-corpus[hf]'") from None

    api = HfApi(token=token)
    try:
        try:
            info = api.dataset_info(repo_id, timeout=30)
        except RepositoryNotFoundError:
            api.create_repo(repo_id, repo_type="dataset", exist_ok=True)
            info = api.dataset_info(repo_id, timeout=30)
        for attempt in range(2):
            if not info.sha or info.siblings is None:
                raise ValueError("Hugging Face response lacks dataset revision or file list")
            remote_files = {file.rfilename for file in info.siblings}
            published = {config for config in CONFIGS if set(_config_files(config)) <= remote_files}
            eurlex = configs.get("eurlex")
            if "eurlex" in published and eurlex is None:
                # Read the same revision we are about to extend, including on conflict retries.
                manifest = api.hf_hub_download(
                    repo_id, "eurlex/dataset.json", repo_type="dataset", revision=info.sha,
                )
                eurlex = load_json(Path(manifest))
            paths: dict[str, Path | bytes] = {SOURCE_CONDITIONS: destination / SOURCE_CONDITIONS}
            for config in configs:
                for name in _config_files(config):
                    paths[name] = destination / name
            if "eurlex" in configs:
                summary = json.dumps(eurlex, ensure_ascii=False, sort_keys=True, indent=2)
                paths["eurlex/dataset.json"] = (summary + "\n").encode()
            operations = [
                CommitOperationAdd(path_in_repo=name, path_or_fileobj=content)
                for name, content in paths.items()
            ]
            operations.append(CommitOperationAdd(
                path_in_repo="README.md",
                path_or_fileobj=_card(
                    set(configs) | published, repo_id,
                    eurlex_types=_declared_eurlex_types(eurlex) if eurlex is not None else None,
                ).encode("utf-8")
            ))
            try:
                return str(api.create_commit(
                    repo_id=repo_id, repo_type="dataset", parent_commit=info.sha,
                    operations=operations,
                    commit_message=f"Publish Italia Corpus ({', '.join(sorted(configs))})",
                ).commit_url)
            except HfHubHTTPError as exc:
                status = getattr(getattr(exc, "response", None), "status_code", None)
                if attempt or status not in (409, 412):
                    raise
                info = api.dataset_info(repo_id, timeout=30)
    except HfHubHTTPError as exc:
        status = getattr(getattr(exc, "response", None), "status_code", None)
        message = "Hugging Face upload failed"
        if status:
            message += f" (HTTP {status})"
        raise ValueError(message) from None
    raise AssertionError("Upload attempts exhausted")


def publish_hf(
    destination: Path,
    *,
    snapshot: Path | None = None,
    normattiva_artifacts: Path | None = None,
    gazzetta_archive: Path | None = None,
    eurlex_archive: Path | None = None,
    normattiva_reference: Path | None = None,
    max_chars: int = DEFAULT_CHUNK_MAX_CHARS,
    dry_run: bool = False,
    repo_id: str = "",
    token: str = "",
    reuse_stage: bool = False,
) -> dict:
    if not dry_run:
        if not repo_id:
            raise ValueError("Set --repo-id or HF_DATASET_REPO for upload")
        token = token or hf_token()
        if not token:
            raise ValueError("Set HF_TOKEN or HF_TOKEN_FILE for upload")
    started = time.monotonic()
    if reuse_stage:
        if (
            snapshot is not None
            or normattiva_artifacts is not None
            or gazzetta_archive is not None
            or eurlex_archive is not None
            or normattiva_reference is not None
        ):
            raise ValueError(
                "--reuse-stage does not take --normattiva, --normattiva-artifacts, --gazzetta, "
                "--eurlex, or --normattiva-reference"
            )
        configs = _verify_stage(destination)
    else:
        configs = stage_hf(
            destination,
            snapshot=snapshot,
            normattiva_artifacts=normattiva_artifacts,
            gazzetta_archive=gazzetta_archive,
            eurlex_archive=eurlex_archive,
            normattiva_reference=normattiva_reference,
            max_chars=max_chars,
        )
    stage_files = ["README.md", SOURCE_CONDITIONS]
    for config in configs:
        stage_files.extend(_config_files(config))
    stage_bytes = sum((destination / name).stat().st_size for name in stage_files)
    logger.info("Hugging Face %s took %.1fs (%d bytes)",
                "stage verification" if reuse_stage else "export", time.monotonic() - started,
                stage_bytes)
    result = {"staging": str(destination), "configs": configs}
    if not dry_run:
        started = time.monotonic()
        try:
            result["commit_url"] = _upload(destination, configs, repo_id, token)
        finally:
            logger.info("Hugging Face upload attempt took %.1fs (%d staged bytes)",
                        time.monotonic() - started, stage_bytes)
    return result

"""Incremental, revision-pinned embeddings and SQLite/NumPy hybrid retrieval."""

from __future__ import annotations

import hashlib
import heapq
import json
import os
import re
import sqlite3
import time
from collections.abc import Iterator, Sequence
from itertools import batched, groupby
from pathlib import Path

from .akn import _iso_date
from .config import WORKER_PROCESSES
from .dataset import _chunk_record, open_index, write_json

GEMMA = "google/embeddinggemma-2"
E5 = "intfloat/multilingual-e5-small"
ITALIAN_STOPWORDS = frozenset({
    "a", "ad", "agli", "ai", "al", "all", "alla", "alle", "allo",
    "anche", "c", "che", "chi", "ci", "coi", "col", "come", "con", "cui",
    "d", "da", "dagli", "dai", "dal", "dall", "dalla", "dalle", "dallo",
    "degli", "dei", "del", "dell", "della", "delle", "dello", "di", "dove",
    "e", "ed", "era", "erano", "essere", "è", "é",
    "fra", "gli", "ha", "hai", "hanno", "ho",
    "i", "il", "in", "l", "la", "le", "li", "lo", "loro",
    "ma", "me", "mi", "ne", "negli", "nei", "nel", "nell", "nella", "nelle", "nello",
    "noi", "non", "o", "od", "per", "perché", "perche", "più", "piu", "poi", "può", "puo",
    "quale", "quali", "quando", "quanta", "quante", "quanti", "quanto",
    "quel", "quell", "quella", "quelle", "quelli", "quello",
    "quest", "questa", "queste", "questi", "questo",
    "se", "sei", "si", "sia", "siamo", "siano", "sono",
    "su", "sua", "sue", "sugli", "sui", "sul", "sull", "sulla", "sulle", "sullo", "suo", "suoi",
    "tra", "tu", "tua", "tue", "tuo", "tuoi",
    "un", "una", "uno", "vi", "voi",
})
_GENERIC_LEGAL_TERMS = frozenset({
    "art", "articolo", "articoli", "comma", "commi", "legge", "leggi",
    "decreto", "decreti", "disposizione", "disposizioni", "norma", "norme",
})
_ITALIAN_SUFFIXES = (
    "amenti", "amento", "imenti", "imento", "azioni", "azione", "izioni", "izione",
    "istiche", "istici", "istica", "istico", "abili", "abile", "ibili", "ibile",
    "tivi", "tive", "tivo", "tiva", "arie", "ario", "aria", "iche", "ichi",
    "ori", "ore", "ici", "ico", "ica", "ari", "i", "e", "o", "a",
)
_CITATION_ARTICLE_RE = re.compile(
    r"\b(?:art(?:icolo|\.)?)\s*(\d+(?:\s*-?\s*(?:bis|ter|quater|quinquies|sexies|septies|octies|novies|decies))?)\b",
    re.IGNORECASE,
)
_CITATION_LAW_RE = re.compile(
    r"\b(?:l\.|legge|d\.?\s*lgs\.?|d\.?\s*l\.?|d\.?\s*p\.?\s*r\.?)\s*(?:n\.?\s*)?(\d+)\s*/\s*(\d{4})\b",
    re.IGNORECASE,
)
_CITATION_CODES = (
    (re.compile(r"\b(?:codice\s+civile|c\.?\s*c\.)(?![\w.])", re.IGNORECASE), "1942-03-16;262"),
    (re.compile(r"\b(?:codice\s+penale|c\.?\s*p\.)(?![\w.])", re.IGNORECASE), "1930-10-19;1398"),
    (re.compile(r"\b(?:codice\s+di\s+procedura\s+civile|c\.?\s*p\.?\s*c\.)(?![\w.])", re.IGNORECASE), "1940-10-28;1443"),
    (re.compile(r"\b(?:codice\s+di\s+procedura\s+penale|c\.?\s*p\.?\s*p\.)(?![\w.])", re.IGNORECASE), "1988-09-22;447"),
    (re.compile(r"\bcostituzione\b", re.IGNORECASE), "costituzione"),
)


class Encoder:
    inference_batch_size = 16

    def __init__(
        self, model: str, revision: str | None = None, dimensions: int | None = None, *,
        inference_batch_size: int | None = None, precision: str = "float32",
        storage_dtype: str = "float32",
    ):
        if model not in {GEMMA, E5}:
            raise ValueError(f"supported models: {GEMMA}, {E5}")
        if precision not in {"float32", "float16", "bfloat16"}:
            raise ValueError("precision must be float32, float16, or bfloat16")
        if storage_dtype not in {"float32", "float16"}:
            raise ValueError("storage_dtype must be float32 or float16")
        if inference_batch_size is not None and inference_batch_size < 1:
            raise ValueError("inference_batch_size must be positive")
        import torch
        from huggingface_hub import HfApi
        from sentence_transformers import SentenceTransformer

        device = "cuda" if torch.cuda.is_available() else "cpu"
        if device == "cpu" or "WORKER_PROCESSES" in os.environ:
            torch.set_num_threads(WORKER_PROCESSES)
        revision = revision or HfApi().model_info(model).sha
        if not revision or not re.fullmatch(r"[0-9a-f]{40}", revision):
            raise ValueError("model revision must be an immutable commit SHA")
        allowed = {128, 256, 512, 768} if model == GEMMA else {384}
        dimensions = dimensions or (768 if model == GEMMA else 384)
        if dimensions not in allowed:
            raise ValueError(f"unsupported dimensions for {model}: {dimensions}")
        self.config: dict = {"model": model, "revision": revision, "dimensions": dimensions,
                       "dtype": storage_dtype, "normalize": True, "prompt_version": 1}
        if model == E5:
            self.config["long_passages"] = "character_weighted_windows_v1"
        if precision != "float32":
            self.config["precision"] = precision
        if inference_batch_size is not None and inference_batch_size != self.inference_batch_size:
            # Batch shape can change the stored float32 values.
            self.inference_batch_size = inference_batch_size
            self.config["inference_batch_size"] = inference_batch_size
        self.model = SentenceTransformer(
            model, revision=revision, device=device,
            trust_remote_code=False,
            model_kwargs={"dtype": getattr(torch, precision)},
            config_kwargs={"vision_config": None, "audio_config": None} if model == GEMMA else {},
        )

    def encode(self, rows: Sequence[dict | str], *, query: bool = False):
        import numpy as np

        pending: list[tuple[int, int, str]] = []
        for owner, row in enumerate(rows):
            text = row if isinstance(row, str) else row["text"]
            title = "none" if isinstance(row, str) else row.get("title") or "none"
            if self.config["model"] == GEMMA:
                value = f"task: search result | query: {text}" if query else f"title: {title} | text: {text}"
            else:
                value = f"query: {text}" if query else f"passage: {title}\n{text}"
            pending.append((owner, 0, value))
        windows: list[tuple[int, int, str]] = []
        max_length = self.model.max_seq_length
        while pending:
            lengths = self.model.tokenizer(
                [value for _, _, value in pending], truncation=False, return_length=True,
            )["length"]
            next_pending = []
            for (owner, start, value), length in zip(pending, lengths, strict=True):
                if length <= max_length:
                    windows.append((owner, start, value))
                    continue
                if query or self.config["model"] != E5:
                    raise ValueError(f"input exceeds {max_length} tokens; use smaller passages")
                content = value.removeprefix("passage: ")
                midpoint = content.rfind(" ", 0, len(content) // 2)
                if midpoint <= 0:
                    midpoint = len(content) // 2
                if midpoint == 0:
                    raise ValueError("model token limit cannot accommodate this passage")
                next_pending.extend([
                    (owner, start, "passage: " + content[:midpoint]),
                    (owner, start + midpoint, "passage: " + content[midpoint:]),
                ])
            pending = next_pending
        # Restore the original left-to-right order before inference and float32 pooling.
        windows.sort()
        texts = [value for _, _, value in windows]
        vectors = self.model.encode(
            texts, batch_size=self.inference_batch_size, show_progress_bar=False,
            convert_to_numpy=True, normalize_embeddings=False, prompt="",
        )
        vectors = np.asarray(vectors[:, :self.config["dimensions"]], dtype=np.float32)
        pooled = np.zeros((len(rows), self.config["dimensions"]), dtype=np.float32)
        for (owner, _, value), vector in zip(windows, vectors, strict=True):
            pooled[owner] += len(value) * vector
        vectors = pooled
        norms = np.linalg.norm(vectors, axis=1, keepdims=True)
        if not np.isfinite(vectors).all() or (norms == 0).any():
            raise ValueError("invalid embedding vector")
        return vectors / norms


def _can_skip_attestation_write(error: sqlite3.OperationalError) -> bool:
    return error.sqlite_errorcode & 0xFF in {sqlite3.SQLITE_READONLY, sqlite3.SQLITE_BUSY}


def _install_attestations(db: sqlite3.Connection) -> None:
    # Keep one generation for the corpus and invalidate individual models on vector writes.
    # Deleting the token keeps the invalidation cheap across a bulk update.
    if db.execute("SELECT 1 FROM sqlite_schema WHERE name='embedding_attestations'").fetchone():
        return
    triggers = [
        f"""CREATE TRIGGER IF NOT EXISTS chunks_attestation_{event} AFTER {event} ON chunks
            BEGIN DELETE FROM index_meta WHERE key='embedding_generation'; END;"""
        for event in ("INSERT", "UPDATE", "DELETE")
    ]
    triggers.extend(
        f"""CREATE TRIGGER IF NOT EXISTS embeddings_attestation_{event} AFTER {event} ON embeddings
            BEGIN DELETE FROM embedding_attestations WHERE {condition}; END;"""
        for event, condition in (
            ("INSERT", "model_key=NEW.model_key"),
            ("UPDATE", "model_key IN (OLD.model_key, NEW.model_key)"),
            ("DELETE", "model_key=OLD.model_key"),
        )
    )
    db.executescript("""
        BEGIN IMMEDIATE;
        CREATE TABLE IF NOT EXISTS embedding_attestations (
            model_key TEXT PRIMARY KEY, generation TEXT NOT NULL
        );
    """ + "\n".join(triggers) + "\nCOMMIT;")


def _attest(db: sqlite3.Connection, model_key: str) -> None:
    db.execute("""
        INSERT OR IGNORE INTO index_meta VALUES ('embedding_generation',lower(hex(randomblob(16))))
    """)
    db.execute("""
        INSERT OR REPLACE INTO embedding_attestations
        SELECT ?,value FROM index_meta WHERE key='embedding_generation'
    """, (model_key,))


def _embeddings_complete(db: sqlite3.Connection, model_key: str, count: int, total: int) -> bool:
    # Matching counts rule out orphan vectors once every chunk has a matching embedding.
    return count == total and db.execute("""
        SELECT 1 FROM chunks c LEFT JOIN embeddings e
        ON e.chunk_id=c.id AND e.model_key=? AND e.sha256=c.sha256
        WHERE e.chunk_id IS NULL LIMIT 1
    """, (model_key,)).fetchone() is None


def _embedding_counts(db: sqlite3.Connection, model_key: str) -> tuple[int, int]:
    count = db.execute(
        "SELECT count(*) FROM embeddings WHERE model_key=?", (model_key,),
    ).fetchone()[0]
    return count, db.execute("SELECT count(*) FROM chunks").fetchone()[0]


def _require_ready(db: sqlite3.Connection) -> None:
    ready = db.execute("SELECT value FROM index_meta WHERE key='dataset_ready'").fetchone()
    if ready and ready[0] != "true":
        raise ValueError("dataset preparation is incomplete; run prepare to resume")


def build_embeddings(
    database: Path, encoder: Encoder, batch_size: int = 32, *, fetch_batch_size: int = 512,
) -> dict:
    """Encode missing and changed passages, committing each page of whole encoding batches."""
    if batch_size < 1:
        raise ValueError("batch_size must be positive")
    if fetch_batch_size < 1:
        raise ValueError("fetch_batch_size must be positive")
    import numpy as np

    # Keep the same rows together in Encoder.encode regardless of the SQLite page size.
    page_size = max(batch_size, fetch_batch_size - fetch_batch_size % batch_size)
    configuration = json.dumps(encoder.config, sort_keys=True)
    model_key = hashlib.sha256(configuration.encode()).hexdigest()
    started = time.perf_counter()
    encoded = 0
    storage_dtype = encoder.config.get("dtype", "float32")
    numpy_dtype = "<f2" if storage_dtype == "float16" else "<f4"
    elem_bytes = 2 if storage_dtype == "float16" else 4
    with open_index(database) as db:
        _require_ready(db)
        db.executescript("""
            CREATE TABLE IF NOT EXISTS embedding_models (key TEXT PRIMARY KEY, config TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS embeddings (
                model_key TEXT NOT NULL, chunk_id TEXT NOT NULL,
                sha256 TEXT NOT NULL, vector BLOB NOT NULL,
                PRIMARY KEY(model_key, chunk_id)
            );
        """)
        _install_attestations(db)
        db.execute("INSERT OR IGNORE INTO embedding_models VALUES (?,?)", (model_key, configuration))
        db.commit()
        data_version = db.execute("PRAGMA data_version").fetchone()[0]
        last_chunk_id: str | None = None
        while True:
            after = "AND c.id>?" if last_chunk_id is not None else ""
            params = (model_key, page_size) if last_chunk_id is None else (
                model_key, last_chunk_id, page_size,
            )
            rows = db.execute(f"""
                SELECT c.id,c.sha256,c.title,c.text FROM chunks c LEFT JOIN embeddings e
                ON e.chunk_id=c.id AND e.model_key=?
                WHERE (e.sha256 IS NULL OR e.sha256<>c.sha256) {after}
                ORDER BY c.id LIMIT ?
            """, params).fetchall()
            if not rows:
                break
            embeddings: list[tuple[str, str, str, bytes]] = []
            for offset in range(0, len(rows), batch_size):
                batch = rows[offset:offset + batch_size]
                vectors = np.ascontiguousarray(encoder.encode([dict(row) for row in batch]), dtype=numpy_dtype)
                embeddings.extend(
                    (model_key, row["id"], row["sha256"], vector.tobytes())
                    for row, vector in zip(batch, vectors, strict=True)
                )
                encoded += len(batch)
                if encoded % (batch_size * 10) == 0:
                    print(f"embedded {encoded} passages in {time.perf_counter() - started:.1f}s", flush=True)
            db.executemany("INSERT OR REPLACE INTO embeddings VALUES (?,?,?,?)", embeddings)
            db.commit()
            last_chunk_id = rows[-1]["id"]
        db.execute("BEGIN IMMEDIATE")
        _require_ready(db)
        db.execute("DELETE FROM embeddings WHERE chunk_id NOT IN (SELECT id FROM chunks)")
        count, total = _embedding_counts(db, model_key)
        # A concurrent write may have changed a chunk before the last processed ID.
        unchanged = data_version == db.execute("PRAGMA data_version").fetchone()[0]
        complete = count == total and (
            unchanged or _embeddings_complete(db, model_key, count, total)
        )
        if complete:
            _attest(db, model_key)
            db.execute("INSERT OR REPLACE INTO index_meta VALUES ('active_model',?)", (model_key,))
        db.commit()
        db.execute("PRAGMA wal_checkpoint(PASSIVE)")
    result = {"model_key": model_key, **encoder.config, "encoded": encoded, "total": total,
              "vectors": count, "complete": complete,
              "elapsed_seconds": time.perf_counter() - started,
              "vector_bytes": count * encoder.config["dimensions"] * elem_bytes}
    write_json(database.with_name(f"embeddings-{model_key[:12]}.json"), result)
    return result


def _filters(vigente_al: str | None, source: str | None, tipo: str | None,
             include_unknown: bool, source_format: str | None = None) -> tuple[str, list]:
    sql, values = "", []
    if vigente_al:
        if _iso_date(vigente_al) != vigente_al:
            raise ValueError("vigente_al must be YYYY-MM-DD")
        start = "(c.valid_from<=? OR c.valid_from IS NULL)" if include_unknown else "c.valid_from<=?"
        sql += " AND " + start + " AND (c.valid_to IS NULL OR c.valid_to>?)"
        values.extend([vigente_al, vigente_al])
    for column, value in (("fonte", source), ("tipo", tipo), ("fonte_versione", source_format)):
        if value:
            sql += f" AND c.{column}=?"
            values.append(value)
    return sql, values


def _lexical_terms(tokens: Sequence[str]) -> list[str]:
    filtered = [token for token in tokens if token.casefold() not in ITALIAN_STOPWORDS]
    seen: set[str] = set()
    terms: list[str] = []
    for token in filtered or tokens:
        key = token.casefold()
        if key not in seen:
            seen.add(key)
            terms.append(token)
            if len(terms) == 64:
                break
    return terms


def _italian_stem_prefix(term: str) -> str | None:
    """Return a conservative Italian morphological stem prefix for FTS5 expansion."""
    low = term.casefold()
    if len(low) < 7 or not low.isalpha():
        return None
    for suffix in _ITALIAN_SUFFIXES:
        if low.endswith(suffix):
            stem = low[:-len(suffix)]
            if len(stem) >= 5:
                return stem
    return None


def _fts_term_expr(term: str) -> str:
    stem = _italian_stem_prefix(term)
    if stem:
        return f'("{term}" OR "{stem}"*)'
    return f'"{term}"'


def _run_fts_query(
    db: sqlite3.Connection, expression: str, filters: str, values: Sequence, limit: int,
) -> list[str]:
    # ORDER BY rank alone enables FTS5's native rank-ordered scan instead of a temp B-tree sort.
    if not filters:
        return [row[0] for row in db.execute(
            "SELECT id FROM chunks_fts WHERE chunks_fts MATCH ? ORDER BY rank LIMIT ?",
            (expression, limit),
        )]
    return [row[0] for row in db.execute(
        "SELECT c.id FROM chunks_fts f JOIN chunks c ON c.id=f.id "
        "WHERE chunks_fts MATCH ?" + filters + " ORDER BY f.rank LIMIT ?",
        [expression, *values, limit],
    )]


def _citation_matches(
    db: sqlite3.Connection, query: str, filters: str, values: Sequence, limit: int,
) -> list[str]:
    """Boost direct legal citations (e.g. 'art. 575 c.p.', 'art. 2 l. 241/1990')."""
    art_match = _CITATION_ARTICLE_RE.search(query)
    if not art_match:
        return []
    from .refs import normalize_fragment

    anchor = normalize_fragment("art-" + art_match.group(1))
    urn_patterns: list[str] = []
    for pattern, tail in _CITATION_CODES:
        if pattern.search(query):
            urn_patterns.append(f"%{tail}")
    if law_match := _CITATION_LAW_RE.search(query):
        number, year = law_match.groups()
        urn_patterns.append(f"%:{year}-%;{number}")
    if not urn_patterns:
        return []
    like_sql = " OR ".join("c.document_urn LIKE ?" for _ in urn_patterns)
    return [row[0] for row in db.execute(
        f"SELECT c.id FROM chunks c WHERE c.anchor=? AND ({like_sql})"
        + filters + " ORDER BY c.id LIMIT ?",
        [anchor, *urn_patterns, *values, limit],
    )]


def _lexical_matches(
    db: sqlite3.Connection, terms: Sequence[str], filters: str, values: Sequence, limit: int,
    *, query: str = "",
) -> list[str]:
    hits: list[str] = []
    seen: set[str] = set()
    if query:
        for cid in _citation_matches(db, query, filters, values, limit):
            if cid not in seen:
                seen.add(cid)
                hits.append(cid)
    specific = [t for t in terms if t.casefold() not in _GENERIC_LEGAL_TERMS]
    and_terms = specific if len(specific) >= 2 else list(terms)
    if 2 <= len(and_terms) <= 8:
        and_expr = " AND ".join(_fts_term_expr(term) for term in and_terms)
        for cid in _run_fts_query(db, and_expr, filters, values, limit):
            if cid not in seen:
                seen.add(cid)
                hits.append(cid)
                if len(hits) >= limit:
                    return hits
    if len(hits) < limit:
        or_expr = " OR ".join(_fts_term_expr(term) for term in terms)
        for cid in _run_fts_query(db, or_expr, filters, values, limit):
            if cid not in seen:
                seen.add(cid)
                hits.append(cid)
                if len(hits) >= limit:
                    break
    return hits


def _update_best(
    best: list[tuple[float, str]], rows: list, similarities, pool: int,
) -> None:
    import numpy as np

    candidates = np.arange(len(rows))
    if len(best) == pool:
        candidates = np.flatnonzero(similarities >= best[0][0])
    if len(candidates) > pool:
        values = similarities[candidates]
        cutoff = np.partition(values, len(values) - pool)[len(values) - pool]
        higher = candidates[values > cutoff]
        # Rows are ordered by ID, so the last equal scores win the tuple tie-break.
        ties = candidates[values == cutoff][-(pool - len(higher)):]
        candidates = np.concatenate((higher, ties))
    for index in candidates:
        item = (float(similarities[index]), rows[index][0])
        if len(best) < pool:
            heapq.heappush(best, item)
        elif item > best[0]:
            heapq.heapreplace(best, item)


def _semantic_matches(
    cursor: sqlite3.Cursor, vectors: Sequence, pool: int, *, storage_dtype: str = "float32",
) -> list[list[tuple[float, str]]]:
    import numpy as np

    np_dtype = "<f2" if storage_dtype == "float16" else "<f4"
    rankings: list[list[tuple[float, str]]] = [[] for _ in vectors]
    while rows := cursor.fetchmany(4096):
        matrix = np.frombuffer(b"".join(row[1] for row in rows), dtype=np_dtype).reshape(len(rows), -1)
        if np_dtype == "<f2":
            matrix = matrix.astype(np.float32, copy=False)
        # Keep each matrix-vector product identical to a standalone search, including rounding.
        for vector, best in zip(vectors, rankings, strict=True):
            _update_best(best, rows, matrix @ vector, pool)
    return [sorted(best, reverse=True) for best in rankings]


def _search_records(
    db: sqlite3.Connection,
    identifiers: list[str],
    *,
    slim: bool | None = None,
    has_metadata: bool | None = None,
) -> dict[str, dict]:
    if not identifiers:
        return {}
    if slim is None:
        storage = db.execute("SELECT value FROM index_meta WHERE key='storage_schema'").fetchone()
        slim = storage is not None and storage[0] == "2"
    if has_metadata is None:
        has_metadata = any(row["name"] == "document_record" for row in
                           db.execute("PRAGMA table_info(indexed_documents)"))
    fields = ",c.document_urn,c.anchor,c.valid_from,c.valid_to,c.temporal_known,c.title,c.text,c.sha256"
    metadata = "d.document_record" if has_metadata else "NULL AS document_record"
    join = "LEFT JOIN indexed_documents d ON d.urn=c.document_urn" if has_metadata else ""
    placeholders = ",".join("?" for _ in identifiers)
    return {
        row["id"]: _chunk_record(
            row, json.loads(row["document_record"]) if row["document_record"] is not None else None,
            slim,
        )
        for row in db.execute(
            f"SELECT c.id,c.record,{metadata}{fields if slim else ''} "
            f"FROM chunks c {join} WHERE c.id IN ({placeholders})", identifiers,
        )
    }


def _fuse(
    db: sqlite3.Connection,
    lexical: list[str],
    matches: list[tuple[float, str]],
    limit: int,
    *,
    slim: bool | None = None,
    has_metadata: bool | None = None,
) -> list[dict]:
    scores = {identifier: score for score, identifier in matches}
    fused: dict[str, float] = {}
    if lexical and scores:
        weighted: tuple[tuple[float, Sequence[str] | dict[str, float]], ...] = (
            (0.3, lexical), (0.7, scores),
        )
    else:
        weighted = ((1.0, lexical), (1.0, scores))
    for weight, ranking in weighted:
        for rank, identifier in enumerate(ranking, 1):
            fused[identifier] = fused.get(identifier, 0.0) + weight / (60 + rank)
    identifiers = sorted(fused, key=lambda key: (-fused[key], key))[:limit]
    records = _search_records(db, identifiers, slim=slim, has_metadata=has_metadata)
    return [records[identifier]
            | {"score": fused[identifier], "similarity": scores.get(identifier)}
            for identifier in identifiers]


def search(database: Path, query: str, *, mode: str = "hybrid", limit: int = 10,
           vigente_al: str | None = None, source: str | None = None, tipo: str | None = None,
           include_unknown: bool = False, source_format: str | None = None,
           encoder: Encoder | None = None, model_key: str | None = None) -> list[dict]:
    if not database.is_file():
        raise FileNotFoundError(database)
    with open_index(database) as db:
        results, _ = _search_batch(
            db, [query], mode=mode, limit=limit, vigente_al=vigente_al, source=source,
            tipo=tipo, include_unknown=include_unknown, source_format=source_format,
            encoder=encoder, model_key=model_key,
        )
        return results[0]


def _search_batch(
    db: sqlite3.Connection, queries: Sequence[str], *, mode: str, limit: int,
    vigente_al: str | None, encoder: Encoder | None, model_key: str | None,
    source: str | None = None, tipo: str | None = None, include_unknown: bool = False,
    source_format: str | None = None,
) -> tuple[list[list[dict]], Encoder | None]:
    if mode not in {"lexical", "semantic", "hybrid"} or limit < 1 or limit > 1000:
        raise ValueError("invalid search mode or limit")
    terms = []
    for query in queries:
        tokens = re.findall(r"\w+", query, flags=re.UNICODE)
        if not tokens or len(query) > 5000:
            raise ValueError("query must contain text and be at most 5000 characters")
        terms.append(_lexical_terms(tokens) if mode != "semantic" else [])
    filters, values = _filters(vigente_al, source, tipo, include_unknown, source_format)
    semantic: list[list[tuple[float, str]]] = [[] for _ in queries]
    pool = max(100, limit * 5)
    with db:
        has_embeddings = mode != "lexical" and db.execute(
            "SELECT 1 FROM sqlite_schema WHERE name='embeddings'",
        ).fetchone() is not None
        attestations = has_embeddings
        if attestations:
            try:
                _install_attestations(db)
            except sqlite3.OperationalError as error:
                if not _can_skip_attestation_write(error):
                    raise
                db.rollback()
                attestations = False
        # A writer can invalidate a generation while the query is running. Read ranks,
        # vectors and records from the same SQLite snapshot as the freshness check.
        db.execute("BEGIN")
        _require_ready(db)
        pending_attestation = None
        if mode in {"semantic", "hybrid"}:
            active = db.execute("SELECT value FROM index_meta WHERE key='active_model'").fetchone()
            model_key = model_key or (active[0] if active else None)
            if not model_key:
                raise ValueError("no embedding index; run embed first or select lexical mode")
            config_row = db.execute(
                "SELECT config FROM embedding_models WHERE key=?", (model_key,),
            ).fetchone() if has_embeddings else None
            if config_row is None:
                raise ValueError("unknown embedding model key")
            fresh = attestations and db.execute("""
                SELECT 1 FROM embedding_attestations a JOIN index_meta m
                ON m.key='embedding_generation' AND m.value=a.generation
                WHERE a.model_key=?
            """, (model_key,)).fetchone() is not None
            if not fresh:
                if not _embeddings_complete(db, model_key, *_embedding_counts(db, model_key)):
                    raise ValueError("embedding index incomplete or stale; run embed to resume")
                if attestations:
                    pending_attestation = model_key
            config = json.loads(config_row[0])
            encoder = encoder or Encoder(
                config["model"], config["revision"], config["dimensions"],
                inference_batch_size=config.get("inference_batch_size"),
                precision=config.get("precision", "float32"),
                storage_dtype=config.get("dtype", "float32"),
            )
            if encoder.config != config:
                raise ValueError("query encoder does not match the embedding index")
            # Encoding separately also preserves the model's single-query batch shape.
            vectors = [encoder.encode([query], query=True)[0] for query in queries]
            cursor = db.cursor()
            cursor.row_factory = None
            if attestations and not filters:
                cursor.execute(
                    "SELECT chunk_id,vector FROM embeddings WHERE model_key=? ORDER BY chunk_id",
                    (model_key,),
                )
            else:
                cursor.execute(
                    "SELECT c.id,e.vector FROM chunks c JOIN embeddings e ON e.chunk_id=c.id "
                    "AND e.sha256=c.sha256 WHERE e.model_key=?" + filters + " ORDER BY e.chunk_id",
                    [model_key, *values],
                )
            semantic = _semantic_matches(
                cursor, vectors, pool, storage_dtype=config.get("dtype", "float32")
            )
        storage = db.execute("SELECT value FROM index_meta WHERE key='storage_schema'").fetchone()
        slim = storage is not None and storage[0] == "2"
        has_metadata = any(row["name"] == "document_record" for row in
                           db.execute("PRAGMA table_info(indexed_documents)"))
        results = []
        for raw_query, tokens, matches in zip(queries, terms, semantic, strict=True):
            lexical = []
            if tokens:
                lexical_limit = limit if mode == "lexical" else pool
                lexical = _lexical_matches(
                    db, tokens, filters, values, lexical_limit, query=raw_query
                )
            results.append(_fuse(db, lexical, matches, limit, slim=slim, has_metadata=has_metadata))
        if pending_attestation is not None:
            try:
                _attest(db, pending_attestation)
            except sqlite3.OperationalError as error:
                if not _can_skip_attestation_write(error):
                    raise
                db.rollback()
        return results, encoder


def _benchmark_results(
    database: Path, rows: list[dict], mode: str, limit: int,
    encoder: Encoder | None, model_key: str | None,
) -> Iterator[tuple[dict, list[dict], float]]:
    with open_index(database) as db:
        # Bound heaps and materialized results even at large k. Only identical filters
        # can share a vector scan without changing which rows form each 4096-row block.
        batch_size = 1 if mode == "lexical" else max(1, min(64, 1000 // max(1, limit)))
        for date, group in groupby(rows, key=lambda row: row.get("vigente_al")):
            for batch in batched(group, batch_size):
                for row in batch:
                    for target in row.get("relevant", []):
                        if not db.execute("SELECT 1 FROM chunks WHERE document_urn=? AND anchor=?",
                                          (target["urn"], target["anchor"])).fetchone():
                            raise ValueError(f"benchmark target missing for {row['id']}: {target}")
                began = time.perf_counter()
                rankings, encoder = _search_batch(
                    db, [row["query"] for row in batch], mode=mode, limit=limit,
                    vigente_al=date, encoder=encoder, model_key=model_key,
                )
                elapsed = (time.perf_counter() - began) / len(batch)
                for row, results in zip(batch, rankings, strict=True):
                    yield row, results, elapsed


def evaluate(database: Path, questions: Path, *, mode: str = "hybrid", limit: int = 10,
             encoder: Encoder | None = None, model_key: str | None = None) -> dict:
    """Report wall time overall and amortized search time per question in each batch."""
    rows = [json.loads(line) for line in questions.read_text(encoding="utf-8").splitlines() if line.strip()]
    details = []
    started = time.perf_counter()
    reciprocal = recall = hits = answerable = 0.0
    for row, results, elapsed in _benchmark_results(database, rows, mode, limit, encoder, model_key):
        expected = {(r["urn"], r["anchor"]) for r in row.get("relevant", [])}
        seen = set()
        ranks = []
        for index, result in enumerate(results, 1):
            key = result["document_urn"], result["anchor"]
            if key in expected and key not in seen:
                ranks.append(index)
                seen.add(key)
        if expected:
            answerable += 1
            recall += len(seen) / len(expected)
            reciprocal += 1 / ranks[0] if ranks else 0
            hits += bool(ranks)
        details.append({"id": row["id"], "first_relevant_rank": ranks[0] if ranks else None,
                        "answerable": bool(expected), "elapsed_seconds": elapsed,
                        "results": [{"id": r["id"], "similarity": r["similarity"]} for r in results]})
    return {"mode": mode, "k": limit, "queries": len(rows), "answerable": int(answerable),
            "hit_rate": hits / answerable if answerable else None,
            "recall": recall / answerable if answerable else None,
            "mrr": reciprocal / answerable if answerable else None,
            "elapsed_seconds": time.perf_counter() - started, "details": details,
            "note": "Unanswerable cases are recorded for threshold calibration, not scored as retrieval successes."}


def compare_models(database: Path, questions: Path, output: Path) -> dict:
    results = [evaluate(database, questions, mode="lexical")]
    for model in (GEMMA, E5):
        encoder = Encoder(model, dimensions=256 if model == GEMMA else None)
        embeddings = build_embeddings(database, encoder)
        for mode in ("semantic", "hybrid"):
            result = evaluate(database, questions, mode=mode, encoder=encoder,
                              model_key=embeddings["model_key"])
            result.update(encoder.config)
            result["model_key"] = embeddings["model_key"]
            results.append(result)
        write_json(output, {"complete": False, "results": results})
    winner = max(results, key=lambda row: (row["recall"], row["mrr"], -row["elapsed_seconds"]))
    with open_index(database) as db:
        db.execute("INSERT OR REPLACE INTO index_meta VALUES ('preferred_mode',?)", (winner["mode"],))
        if winner.get("model_key"):
            db.execute("INSERT OR REPLACE INTO index_meta VALUES ('active_model',?)", (winner["model_key"],))
    selection = {"complete": True, "scope": "bounded seed; requires independent legal validation",
                 "questions_sha256": hashlib.sha256(questions.read_bytes()).hexdigest(),
                 "winner": {k: v for k, v in winner.items() if k != "details"}, "results": results}
    write_json(output, selection)
    return selection

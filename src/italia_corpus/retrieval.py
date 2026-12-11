"""Incremental, revision-pinned embeddings and SQLite/NumPy hybrid retrieval."""

from __future__ import annotations

import hashlib
import heapq
import json
import re
import time
from collections.abc import Sequence
from pathlib import Path

from .akn import _iso_date
from .dataset import open_index, write_json
from .config import WORKER_PROCESSES

GEMMA = "google/embeddinggemma-2"
E5 = "intfloat/multilingual-e5-small"


class Encoder:
    def __init__(self, model: str, revision: str | None = None, dimensions: int | None = None):
        if model not in {GEMMA, E5}:
            raise ValueError(f"supported models: {GEMMA}, {E5}")
        import torch
        from huggingface_hub import HfApi
        from sentence_transformers import SentenceTransformer

        torch.set_num_threads(WORKER_PROCESSES)
        revision = revision or HfApi().model_info(model).sha
        if not revision or not re.fullmatch(r"[0-9a-f]{40}", revision):
            raise ValueError("model revision must be an immutable commit SHA")
        allowed = {128, 256, 512, 768} if model == GEMMA else {384}
        dimensions = dimensions or (768 if model == GEMMA else 384)
        if dimensions not in allowed:
            raise ValueError(f"unsupported dimensions for {model}: {dimensions}")
        self.config: dict = {"model": model, "revision": revision, "dimensions": dimensions,
                       "dtype": "float32", "normalize": True, "prompt_version": 1}
        if model == E5:
            self.config["long_passages"] = "character_weighted_windows_v1"
        self.model = SentenceTransformer(
            model, revision=revision, device="cuda" if torch.cuda.is_available() else "cpu",
            trust_remote_code=False,
            model_kwargs={"dtype": torch.float32},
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
        # Changing the inference batch size can change the stored float32 values.
        vectors = self.model.encode(texts, batch_size=16, show_progress_bar=False,
                                    convert_to_numpy=True, normalize_embeddings=False, prompt="")
        vectors = np.asarray(vectors[:, :self.config["dimensions"]], dtype=np.float32)
        pooled = np.zeros((len(rows), self.config["dimensions"]), dtype=np.float32)
        for (owner, _, value), vector in zip(windows, vectors, strict=True):
            pooled[owner] += len(value) * vector
        vectors = pooled
        norms = np.linalg.norm(vectors, axis=1, keepdims=True)
        if not np.isfinite(vectors).all() or (norms == 0).any():
            raise ValueError("invalid embedding vector")
        return vectors / norms


def build_embeddings(
    database: Path, encoder: Encoder, batch_size: int = 32, *, fetch_batch_size: int = 512,
) -> dict:
    """Encode missing and changed passages, committing each page of whole encoding batches."""
    if batch_size < 1:
        raise ValueError("batch_size must be positive")
    if fetch_batch_size < 1:
        raise ValueError("fetch_batch_size must be positive")
    # Keep the same rows together in Encoder.encode regardless of the SQLite page size.
    page_size = max(batch_size, fetch_batch_size - fetch_batch_size % batch_size)
    configuration = json.dumps(encoder.config, sort_keys=True)
    model_key = hashlib.sha256(configuration.encode()).hexdigest()
    started = time.perf_counter()
    encoded = 0
    with open_index(database) as db:
        ready = db.execute("SELECT value FROM index_meta WHERE key='dataset_ready'").fetchone()
        if ready and ready[0] != "true":
            raise ValueError("dataset preparation is incomplete; run prepare to resume")
        db.executescript("""
            CREATE TABLE IF NOT EXISTS embedding_models (key TEXT PRIMARY KEY, config TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS embeddings (
                model_key TEXT NOT NULL, chunk_id TEXT NOT NULL,
                sha256 TEXT NOT NULL, vector BLOB NOT NULL,
                PRIMARY KEY(model_key, chunk_id)
            );
        """)
        db.execute("INSERT OR IGNORE INTO embedding_models VALUES (?,?)", (model_key, configuration))
        db.commit()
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
                vectors = encoder.encode([dict(row) for row in batch])
                embeddings.extend(
                    (model_key, row["id"], row["sha256"], vector.astype("<f4").tobytes())
                    for row, vector in zip(batch, vectors, strict=True)
                )
                encoded += len(batch)
                if encoded % (batch_size * 10) == 0:
                    print(f"embedded {encoded} passages in {time.perf_counter() - started:.1f}s", flush=True)
            db.executemany("INSERT OR REPLACE INTO embeddings VALUES (?,?,?,?)", embeddings)
            db.commit()
            last_chunk_id = rows[-1]["id"]
        db.execute("DELETE FROM embeddings WHERE chunk_id NOT IN (SELECT id FROM chunks)")
        count = db.execute("SELECT count(*) FROM embeddings WHERE model_key=?", (model_key,)).fetchone()[0]
        total = db.execute("SELECT count(*) FROM chunks").fetchone()[0]
        db.execute("INSERT OR REPLACE INTO index_meta VALUES ('active_model',?)", (model_key,))
    result = {"model_key": model_key, **encoder.config, "encoded": encoded, "total": total,
              "vectors": count, "complete": count == total,
              "elapsed_seconds": time.perf_counter() - started,
              "vector_bytes": count * encoder.config["dimensions"] * 4}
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


def search(database: Path, query: str, *, mode: str = "hybrid", limit: int = 10,
           vigente_al: str | None = None, source: str | None = None, tipo: str | None = None,
           include_unknown: bool = False, source_format: str | None = None,
           encoder: Encoder | None = None, model_key: str | None = None) -> list[dict]:
    if not database.is_file():
        raise FileNotFoundError(database)
    if mode not in {"lexical", "semantic", "hybrid"} or limit < 1 or limit > 1000:
        raise ValueError("invalid search mode or limit")
    tokens = re.findall(r"\w+", query, flags=re.UNICODE)
    if not tokens or len(query) > 5000:
        raise ValueError("query must contain text and be at most 5000 characters")
    filters, values = _filters(vigente_al, source, tipo, include_unknown, source_format)
    lexical: list[str] = []
    semantic: list[str] = []
    scores: dict[str, float] = {}
    pool = max(100, limit * 5)
    with open_index(database) as db:
        ready = db.execute("SELECT value FROM index_meta WHERE key='dataset_ready'").fetchone()
        if ready and ready[0] != "true":
            raise ValueError("dataset preparation is incomplete; run prepare to resume")
        if mode in {"lexical", "hybrid"}:
            expression = " OR ".join('"' + token + '"' for token in tokens[:64])
            lexical = [row[0] for row in db.execute(
                "SELECT c.id FROM chunks_fts f JOIN chunks c ON c.id=f.id "
                "WHERE chunks_fts MATCH ?" + filters + " ORDER BY rank,c.id LIMIT ?",
                [expression, *values, pool],
            )]
        if mode in {"semantic", "hybrid"}:
            import numpy as np

            active = db.execute("SELECT value FROM index_meta WHERE key='active_model'").fetchone()
            model_key = model_key or (active[0] if active else None)
            if not model_key:
                raise ValueError("no embedding index; run embed first or select lexical mode")
            config_row = db.execute("SELECT config FROM embedding_models WHERE key=?", (model_key,)).fetchone()
            if config_row is None:
                raise ValueError("unknown embedding model key")
            if db.execute("""
                SELECT 1 FROM chunks c LEFT JOIN embeddings e
                ON e.chunk_id=c.id AND e.model_key=? AND e.sha256=c.sha256
                WHERE e.chunk_id IS NULL LIMIT 1
            """, (model_key,)).fetchone():
                raise ValueError("embedding index incomplete or stale; run embed to resume")
            config = json.loads(config_row[0])
            encoder = encoder or Encoder(config["model"], config["revision"], config["dimensions"])
            if encoder.config != config:
                raise ValueError("query encoder does not match the embedding index")
            vector = encoder.encode([query], query=True)[0]
            cursor = db.execute(
                "SELECT c.id,e.vector FROM chunks c JOIN embeddings e ON e.chunk_id=c.id "
                "AND e.sha256=c.sha256 WHERE e.model_key=?" + filters,
                [model_key, *values],
            )
            best: list[tuple[float, str]] = []
            while rows := cursor.fetchmany(4096):
                matrix = np.frombuffer(b"".join(row[1] for row in rows), dtype="<f4").reshape(len(rows), -1)
                similarities = matrix @ vector
                for row, similarity in zip(rows, similarities, strict=True):
                    item = (float(similarity), row[0])
                    if len(best) < pool:
                        heapq.heappush(best, item)
                    elif item > best[0]:
                        heapq.heapreplace(best, item)
            semantic = [identifier for _, identifier in sorted(best, reverse=True)]
            scores.update({identifier: score for score, identifier in best})
        fused: dict[str, float] = {}
        for ranking in (lexical, semantic):
            for rank, identifier in enumerate(ranking, 1):
                fused[identifier] = fused.get(identifier, 0) + 1 / (60 + rank)
        identifiers = sorted(fused, key=lambda key: (-fused[key], key))[:limit]
        return [json.loads(db.execute("SELECT record FROM chunks WHERE id=?", (identifier,)).fetchone()[0])
                | {"score": fused[identifier], "similarity": scores.get(identifier)}
                for identifier in identifiers]


def evaluate(database: Path, questions: Path, *, mode: str = "hybrid", limit: int = 10,
             encoder: Encoder | None = None, model_key: str | None = None) -> dict:
    rows = [json.loads(line) for line in questions.read_text(encoding="utf-8").splitlines() if line.strip()]
    details = []
    started = time.perf_counter()
    reciprocal = recall = hits = answerable = 0.0
    with open_index(database) as db:
        for row in rows:
            relevant = row.get("relevant", [])
            for target in relevant:
                if not db.execute("SELECT 1 FROM chunks WHERE document_urn=? AND anchor=?",
                                  (target["urn"], target["anchor"])).fetchone():
                    raise ValueError(f"benchmark target missing for {row['id']}: {target}")
            began = time.perf_counter()
            results = search(database, row["query"], mode=mode, limit=limit,
                             vigente_al=row.get("vigente_al"), encoder=encoder, model_key=model_key)
            expected = {(r["urn"], r["anchor"]) for r in relevant}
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
                            "answerable": bool(expected), "elapsed_seconds": time.perf_counter() - began,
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

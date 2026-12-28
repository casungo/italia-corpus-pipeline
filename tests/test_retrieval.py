import hashlib
import json
import random
import re
import sqlite3
import sys
from contextlib import contextmanager
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

import pytest

from italia_corpus import dataset, retrieval
from italia_corpus.akn import akn_xml_to_markdown
from italia_corpus.converter import (
    ConversionReport, discover_candidate, discover_candidates, render_candidates, select_canonical,
)
from italia_corpus.dataset import chunk_records, prepare_dataset
from italia_corpus.retrieval import E5, GEMMA, Encoder, build_embeddings, evaluate, search
from italia_corpus.snapshot import build_sqlite, write_indexes

FIXTURES = Path(__file__).parent / "fixtures"


def snapshot(root):
    report = ConversionReport()
    candidates = select_canonical(discover_candidates([("Test", "M", FIXTURES)], report), report)
    render_candidates(candidates, root, report)
    write_indexes(root, candidates, report, 1, 1)
    return root


class FakeEncoder:
    config = {"model": "fixture", "revision": "a" * 40, "dimensions": 3,
              "dtype": "float32", "normalize": True, "prompt_version": 1}

    def encode(self, rows, *, query=False):
        np = pytest.importorskip("numpy")
        result = []
        for row in rows:
            text = (row if isinstance(row, str) else row["text"]).lower()
            values = np.array([1 + text.count("capacità"), 1 + text.count("omicidio"),
                               1 + text.count("abrogato")], dtype=np.float32)
            result.append(values / np.linalg.norm(values))
        return np.array(result)


def test_missing_dates_are_sql_null_not_the_string_null(tmp_path):
    snapshot(tmp_path)
    build_sqlite(tmp_path, tmp_path / "corpus.sqlite")
    with sqlite3.connect(tmp_path / "corpus.sqlite") as db:
        assert db.execute("SELECT count(*) FROM documents WHERE valid_from='null'").fetchone()[0] == 0
        assert db.execute("SELECT count(*) FROM documents WHERE valid_from IS NULL").fetchone()[0] > 0


def test_unresolved_events_are_unknown_and_generation_is_not_entry_into_force():
    source = (FIXTURES / "temporal.xml").read_text().replace('start="#start-v1"', 'start="#missing"')
    fm, _, stats = akn_xml_to_markdown(source, {}, "atti/test.md", "M")
    assert fm.entrata_in_vigore is None and fm.stato_atto == "ignoto"
    assert stats.article_intervals[0]["valid_from"] is None


def test_standard_expression_dates_inline_spacing_and_math_are_preserved():
    source = (FIXTURES / "codice_civile.xml").read_text()
    source = source.replace("</identification>", '<FRBRExpression><FRBRdate date="2024-01-02"/></FRBRExpression></identification>')
    source = source.replace("La capacità giuridica", 'La <b>capacità</b> giuridica x<sup>2</sup><br/>H<sub>2</sub>O')
    fm, markdown, _ = akn_xml_to_markdown(source, {}, "atti/test.md")
    assert fm.versione_data == "2024-01-02"
    assert "La capacità giuridica x<sup>2</sup>\nH<sub>2</sub>O" in markdown


def test_collision_preserves_published_paths_and_adds_new_act(tmp_path):
    report = ConversionReport()
    first = discover_candidate("Test", "V", "first.xml", (FIXTURES / "codice_civile.xml").read_bytes(), report)
    second = replace(first, metadata=replace(first.metadata, urn="urn:nir:stato:costituzione:1947-12-27;costituzione"))
    chosen = select_canonical([second, first], report, {first.metadata.urn: first.repo_path})
    assert next(c for c in chosen if c.metadata.urn == first.metadata.urn).repo_path == first.repo_path
    assert len({c.repo_path for c in chosen}) == 2


def test_prepare_is_incremental_typed_and_retains_temporal_versions(tmp_path):
    source = snapshot(tmp_path / "source")
    destination = tmp_path / "dataset"
    first = prepare_dataset(source, destination)
    second = prepare_dataset(source, destination)
    assert first["changed_documents"] > 0 and second["changed_documents"] == 0
    assert first["chunks"] == second["chunks"]
    records = [json.loads(line) for line in (destination / "chunks.jsonl").read_text().splitlines()]
    assert any(r["anchor"] == "art-1" and r["valid_to"] == "2022-01-01" for r in records)
    known = sum(r["temporal_known"] for r in records)
    assert 0 < known < len(records)
    assert second["passages_with_known_start"] == known
    assert second["passages_with_unknown_start"] == len(records) - known
    assert all(r["fonte_url"] and r["sha256"] for r in records)
    import pyarrow.parquet as pq
    assert pq.read_table(destination / "chunks.parquet").num_rows == first["chunks"]
    manifest = json.loads((source / "manifest.json").read_text())
    manifest["coverage_date"] = "2030-01-01"
    (source / "manifest.json").write_text(json.dumps(manifest))
    third = prepare_dataset(source, destination)
    assert third["changed_documents"] == 0
    records = [json.loads(line) for line in (destination / "chunks.jsonl").read_text().splitlines()]
    assert all(row["snapshot_date"] == "2030-01-01" for row in records)


def test_index_only_updates_sqlite_and_leaves_existing_exports_alone(tmp_path, monkeypatch):
    import pyarrow as pa

    source = snapshot(tmp_path / "source")
    destination = tmp_path / "dataset"
    database = destination / "search.sqlite"

    def forbid_exports(*args):
        pytest.fail("index-only preparation opened an export writer")

    with monkeypatch.context() as patch:
        patch.setattr(dataset, "_export_records", forbid_exports)
        first = prepare_dataset(source, destination, index_only=True)
    assert first["chunks"] > 0
    assert (destination / "SOURCE_CONDITIONS.md").read_bytes() == dataset.SOURCE_CONDITIONS_BYTES
    assert {file.name for file in destination.iterdir()} == {
        "search.sqlite", "SOURCE_CONDITIONS.md", "dataset.json",
    }

    def forbid_jsonl_reread(*args):
        pytest.fail("preparation reread JSONL to write Parquet")

    monkeypatch.setattr(dataset, "_parquet", forbid_jsonl_reread)
    assert prepare_dataset(source, destination)["changed_documents"] == 0
    assert pa.cpu_count() == dataset.WORKER_PROCESSES
    exports = {
        name: (destination / name).read_bytes()
        for name in ("documents.jsonl", "documents.parquet", "chunks.jsonl", "chunks.parquet")
    }
    (source / "atti/020G0009.md").unlink()
    monkeypatch.setattr(dataset, "_export_records", forbid_exports)
    result = prepare_dataset(source, destination, index_only=True)
    assert result["removed_documents"] == 1 and result["chunks"] < first["chunks"]
    assert json.loads((destination / "dataset.json").read_text()) == result
    assert not search(database, "abrogato", mode="lexical")
    assert all((destination / name).read_bytes() == contents for name, contents in exports.items())


@pytest.mark.parametrize("legacy_index", [False, True])
def test_provenance_refresh_keeps_chunk_rows_and_attested_embeddings(tmp_path, legacy_index):
    import pyarrow.parquet as pq

    source = snapshot(tmp_path / "source")
    destination = tmp_path / "dataset"
    database = destination / "search.sqlite"
    prepare_dataset(source, destination)
    initial = [json.loads(line) for line in (destination / "chunks.jsonl").read_text().splitlines()]
    with sqlite3.connect(database) as db:
        if legacy_index:
            db.execute("DELETE FROM index_meta WHERE key='storage_schema'")
            db.execute("ALTER TABLE indexed_documents DROP COLUMN document_record")
            db.execute("ALTER TABLE chunks DROP COLUMN fts_rowid")
            db.executemany("UPDATE chunks SET record=? WHERE id=?", (
                (json.dumps(row, ensure_ascii=False), row["id"]) for row in initial
            ))
        else:
            for record, in db.execute("SELECT record FROM chunks"):
                assert set(json.loads(record)) == {"version", "kind", "part"}
        # A DELETE followed by reinsertion could leave identical row values.
        for action in ("INSERT", "UPDATE", "DELETE"):
            db.execute(f"""
                CREATE TRIGGER reject_chunk_{action} BEFORE {action} ON chunks
                BEGIN SELECT RAISE(FAIL, 'provenance refresh rewrote a chunk'); END
            """)

    encoder = FakeEncoder()
    assert build_embeddings(database, encoder)["complete"]
    before = search(database, "capacità", mode="semantic", encoder=encoder)
    target = source / "atti/042U0262.md"
    urn = next(row["document_urn"] for row in initial if row["path"] == "atti/042U0262.md")
    raw = re.sub(r"(?m)^acquisito_il: .*", "acquisito_il: 2030-01-01", target.read_text())
    target.write_text(raw, encoding="utf-8")
    manifest_path = source / "manifest.json"
    manifest = json.loads(manifest_path.read_text())
    manifest.update(coverage_date="2030-01-01", fallbacks=[{"urn": urn, "reason": "source fallback"}])
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")

    assert prepare_dataset(source, destination)["changed_documents"] == 0
    records = [json.loads(line) for line in (destination / "chunks.jsonl").read_text().splitlines()]
    assert pq.read_table(destination / "chunks.parquet").to_pylist() == records
    assert all(row["snapshot_date"] == "2030-01-01" for row in records)
    assert {row["id"]: row["sha256"] for row in records} == {
        row["id"]: row["sha256"] for row in initial
    }
    for row in records:
        if row["document_urn"] == urn:
            assert row["preserved"] and row["preservation_reason"] == "source fallback"
            assert row["acquisito_il"] == "2030-01-01"
            assert row["source_sha256"] == hashlib.sha256(raw.encode()).hexdigest()

    with sqlite3.connect(database) as db:
        assert db.execute("""
            SELECT 1 FROM embedding_attestations a JOIN index_meta m
            ON m.key='embedding_generation' AND m.value=a.generation
        """).fetchone()
    after = search(database, "capacità", mode="semantic", encoder=encoder)
    expected = {row["id"]: row for row in records}
    assert after == [expected[row["id"]] | {
        "score": row["score"], "similarity": row["similarity"],
    } for row in before]


@pytest.mark.parametrize("legacy_index", [False, True])
def test_prepare_maintains_fts_with_rowid_lookups(tmp_path, monkeypatch, legacy_index):
    source = snapshot(tmp_path / "source")
    destination = tmp_path / "dataset"
    database = destination / "search.sqlite"
    removed_act = source / "atti/020G0009.md"
    removed_text = removed_act.read_bytes()
    removed_act.unlink()
    prepare_dataset(source, destination)
    if legacy_index:
        with sqlite3.connect(database) as db:
            db.execute("ALTER TABLE chunks DROP COLUMN fts_rowid")
            db.execute("UPDATE chunks_fts SET rowid=rowid+10000")

    plans = []
    open_index = dataset.open_index

    @contextmanager
    def trace_fts_deletes(path):
        deletes = set()

        def trace(statement):
            if statement.lstrip().startswith("DELETE FROM chunks_fts"):
                deletes.add(statement)

        with open_index(path) as db:
            db.set_trace_callback(trace)
            yield db
            db.set_trace_callback(None)
            for statement in deletes:
                plans.append([row[3] for row in db.execute("EXPLAIN QUERY PLAN " + statement)])

    monkeypatch.setattr(dataset, "open_index", trace_fts_deletes)
    removed_act.write_bytes(removed_text)
    assert prepare_dataset(source, destination)["changed_documents"] == 1
    assert not plans
    assert search(database, "abrogato", mode="lexical")

    changed_act = source / "atti/042U0262.md"
    changed_act.write_text(changed_act.read_text().replace("si acquista", "diventa esercitabile"))
    removed_act.unlink()
    result = prepare_dataset(source, destination)
    assert result["changed_documents"] == result["removed_documents"] == 1
    assert len(plans) == 2
    for plan in plans:
        [fts_step] = [step for step in plan if "chunks_fts VIRTUAL TABLE INDEX" in step]
        assert fts_step.endswith(":=")

    with sqlite3.connect(database) as db:
        db.execute("INSERT INTO chunks_fts(chunks_fts) VALUES ('integrity-check')")
        assert db.execute("SELECT id,title,text,rowid FROM chunks_fts ORDER BY id").fetchall() == (
            db.execute("SELECT id,title,text,fts_rowid FROM chunks ORDER BY id").fetchall()
        )
    assert search(database, "esercitabile", mode="lexical")
    assert not search(database, "acquista abrogato", mode="lexical")
    passages = (destination / "chunks.jsonl").read_bytes()
    plans.clear()
    result = prepare_dataset(source, destination)
    assert result["changed_documents"] == result["removed_documents"] == 0
    assert not plans
    assert (destination / "chunks.jsonl").read_bytes() == passages


def test_chunking_bounds_and_content_hashes():
    doc = {"urn": "urn:test", "text": "Una frase lunga. " * 500,
           "fonte": "Test", "titolo": "Titolo"}
    chunks = list(chunk_records(doc, 200))
    assert len(chunks) > 1 and max(len(c["text"]) for c in chunks) <= 200
    assert len({c["id"] for c in chunks}) == len(chunks)
    assert all(c["temporal_known"] is False for c in chunks)


def test_pieces_bounds_punctuation_abbreviations_and_continuation_prefix():
    inputs = [
        "", " \u2003\xa0", " \u2003\x85parola\xa0\u202f ",
        "\n\n".join(("Primo paragrafo. Seconda frase " * 11, "Nuovo paragrafo. " * 37)),
        "\u2003" * 129 + "é" * 289 + "\u202f" * 253,
        ("abc\u3000def. \n\n" + "ø" * 137 + " ! ") * 1900,
    ]
    randomizer = random.Random(792)
    alphabet = ["x", ".", "\n", " ", "\t", "à", "\u2003", "\xa0", "\x1f"]
    for limit in (1, 2, 7, 100, 101, 1200):
        for text in inputs[:-1] + [
            "".join(randomizer.choices(alphabet, k=length))
            for length in (limit - 1, limit, limit + 1, 2 * limit + 1, 5 * limit - 1)
        ]:
            pieces = list(dataset._pieces(text, limit))
            if not text.strip():
                assert pieces == []
            else:
                assert pieces
                assert all(0 < len(p) <= limit for p in pieces)
                assert all(p == p.strip() for p in pieces)
                # Splitting on ". " must keep the period at the end of the preceding piece.
                if ". " in text and not text.lstrip().startswith("."):
                    assert all(not p.startswith(". ") for p in pieces[1:])

    # Sentence splits preserve the period on the preceding chunk and avoid legal abbreviations.
    legal = (
        "Ai sensi dell'art. 1 del R. decreto n. 262 del 1942 e del D.Lgs. 36/2023, "
        "si applicano le disposizioni del c.p.c. vigenti. "
        "Il termine decorre dalla pubblicazione in Gazzetta Ufficiale. "
        "Le parti possono produrre memorie integrative entro trenta giorni."
    )
    pieces = list(dataset._pieces(legal, 130))
    assert len(pieces) >= 2
    assert all(len(p) <= 130 for p in pieces)
    assert all(not p.startswith(".") for p in pieces)
    assert pieces[0].endswith("vigenti.")
    assert pieces[1].startswith("Il termine")

    # Continuation chunks repeat the article heading while staying within max_chars.
    article_body = (
        "## Art. 575 — Omicidio\n\n"
        + ("Chiunque cagiona la morte di un uomo è punito con la reclusione. " * 6)
    )
    doc = {
        "urn": "urn:test", "titolo": "Codice penale",
        "text": '<a id="art-575" data-akn-name="article"></a>\n' + article_body,
    }
    chunks = list(chunk_records(doc, 160))
    assert len(chunks) >= 3
    assert all(len(c["text"]) <= 160 for c in chunks)
    assert chunks[0]["text"].startswith("## Art. 575 — Omicidio\n\n")
    assert all(c["text"].startswith("## Art. 575 — Omicidio\n\n") for c in chunks[1:])
    assert all(not c["text"].removeprefix("## Art. 575 — Omicidio\n\n").startswith(".") for c in chunks[1:])

    raw = " \u2003" + "Paragrafo [link](https://example.org) <a id=\"x\"></a>.\n\n" * 120
    chunks = list(chunk_records({"urn": "urn:test", "text": raw, "titolo": "Titolo"}, 101))
    assert chunks
    for number, chunk in enumerate(chunks):
        assert chunk["id"] == f"urn:test#documento:1:{number}"
        assert len(chunk["text"]) <= 101
        assert chunk["sha256"] == hashlib.sha256(("Titolo\n" + chunk["text"]).encode()).hexdigest()


def test_embedding_resume_filters_and_hybrid_retrieval(tmp_path):
    source = snapshot(tmp_path / "source")
    prepare_dataset(source, tmp_path / "dataset")
    database = tmp_path / "dataset" / "search.sqlite"
    model = FakeEncoder()
    first = build_embeddings(database, model)
    second = build_embeddings(database, model)
    assert first["complete"] and first["encoded"] > 0 and second["encoded"] == 0
    rows = search(database, "capacità giuridica", encoder=model)
    assert rows and any(r["document_urn"].endswith("1942-03-16;262") for r in rows)
    historical = search(database, "Testo abrogato", mode="lexical", vigente_al="2021-01-01")
    assert historical and all(r["valid_from"] for r in historical)
    assert all(r["anchor"] != "art-1-v2" for r in historical)
    current = search(database, "Testo abrogato", mode="lexical", vigente_al="2023-01-01")
    assert not current
    with pytest.raises(ValueError, match="YYYY-MM-DD"):
        search(database, "prova", mode="lexical", vigente_al="2022-99-99")
    assert not search(database, "prova", mode="lexical", source="missing")
    with sqlite3.connect(database) as db:
        db.execute("UPDATE chunks SET sha256='changed' WHERE id=(SELECT id FROM chunks LIMIT 1)")
    with pytest.raises(ValueError, match="incomplete or stale"):
        search(database, "capacità", encoder=model)


@pytest.mark.parametrize("initially_attested", [False, True])
def test_search_attests_once_and_uses_direct_vector_scan(tmp_path, monkeypatch, initially_attested):
    source = snapshot(tmp_path / "source")
    destination = tmp_path / "dataset"
    database = destination / "search.sqlite"
    prepare_dataset(source, destination, index_only=True)
    encoder = FakeEncoder()
    build_embeddings(database, encoder)
    if not initially_attested:
        with sqlite3.connect(database) as db:
            for table in ("chunks", "embeddings"):
                for event in ("INSERT", "UPDATE", "DELETE"):
                    db.execute(f"DROP TRIGGER {table}_attestation_{event}")
            db.execute("DROP TABLE embedding_attestations")
            db.execute("DELETE FROM index_meta WHERE key='embedding_generation'")

    statements = []

    @contextmanager
    def trace_search(path):
        with dataset.open_index(path) as db:
            db.set_trace_callback(statements.append)
            yield db

    monkeypatch.setattr(retrieval, "open_index", trace_search)
    first = search(database, "capacità", mode="semantic", encoder=encoder, limit=3)
    assert first
    assert sum("LEFT JOIN embeddings e" in sql for sql in statements) == (not initially_attested)
    assert sum("FROM chunks c " in sql and "c.id IN (" in sql for sql in statements) == 1
    statements.clear()
    assert search(database, "capacità", mode="semantic", encoder=encoder, limit=3) == first
    assert not any("LEFT JOIN embeddings e" in sql for sql in statements)
    assert any("SELECT chunk_id,vector FROM embeddings" in sql for sql in statements)


@pytest.mark.parametrize("mutation", [
    "UPDATE chunks SET sha256='wrong' WHERE id=(SELECT min(id) FROM chunks)",
    "DELETE FROM chunks WHERE id=(SELECT min(id) FROM chunks)",
    "UPDATE embeddings SET sha256='wrong' WHERE chunk_id=(SELECT min(chunk_id) FROM embeddings)",
    "DELETE FROM embeddings WHERE chunk_id=(SELECT min(chunk_id) FROM embeddings)",
    "INSERT INTO embeddings SELECT model_key,'orphan',sha256,vector FROM embeddings LIMIT 1",
])
def test_raw_sql_mutations_invalidate_attested_embeddings(tmp_path, mutation):
    source = snapshot(tmp_path / "source")
    destination = tmp_path / "dataset"
    database = destination / "search.sqlite"
    prepare_dataset(source, destination, index_only=True)
    encoder = FakeEncoder()
    assert build_embeddings(database, encoder)["complete"]
    assert search(database, "capacità", mode="semantic", encoder=encoder)
    with sqlite3.connect(database) as db:
        db.execute(mutation)
    with pytest.raises(ValueError, match="incomplete or stale"):
        search(database, "capacità", mode="semantic", encoder=encoder)
    assert build_embeddings(database, encoder)["complete"]
    assert search(database, "capacità", mode="semantic", encoder=encoder)


def test_search_cannot_attest_an_old_snapshot_after_concurrent_mutation(tmp_path, monkeypatch):
    source = snapshot(tmp_path / "source")
    destination = tmp_path / "dataset"
    database = destination / "search.sqlite"
    prepare_dataset(source, destination, index_only=True)
    encoder = FakeEncoder()
    build_embeddings(database, encoder)
    with sqlite3.connect(database) as db:
        db.execute("DELETE FROM embedding_attestations")

    encode = encoder.encode

    def mutate_during_query(rows, *, query=False):
        assert query
        with sqlite3.connect(database) as db:
            db.execute("UPDATE chunks SET sha256='wrong' WHERE id=(SELECT min(id) FROM chunks)")
        return encode(rows, query=query)

    monkeypatch.setattr(encoder, "encode", mutate_during_query)
    assert search(database, "capacità", mode="semantic", encoder=encoder)
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT count(*) FROM embedding_attestations").fetchone()[0] == 0
    with pytest.raises(ValueError, match="incomplete or stale"):
        search(database, "capacità", mode="semantic", encoder=encoder)


def test_vector_search_matches_exact_ranking_across_blocks_and_ties(tmp_path):
    np = pytest.importorskip("numpy")
    database = tmp_path / "search.sqlite"
    identifiers = [f"chunk-{index:04}" for index in range(4300)] + ["chunk-é", "chunk-𐌀"]

    def similarity(identifier):
        return 0.75 if identifier[-1] in "024é𐌀" else 0.25

    class TiedEncoder(FakeEncoder):
        def encode(self, rows, *, query=False):
            if query:
                return np.array([[1., 0., 0.]], dtype=np.float32)
            return np.array([
                [similarity(row["id"]), 0., 0.] for row in rows
            ], dtype=np.float32)

    with dataset.open_index(database) as db:
        db.executemany(
            "INSERT INTO chunks (id,document_urn,anchor,title,text,sha256,record,temporal_known,fonte) "
            "VALUES (?,'urn:test','art-1','Titolo','testo','hash',?,0,'Test')",
            ((identifier, json.dumps({"id": identifier})) for identifier in reversed(identifiers)),
        )
    encoder = TiedEncoder()
    assert build_embeddings(database, encoder)["complete"]
    limit = 100
    expected = sorted(identifiers, key=lambda identifier: (similarity(identifier), identifier),
                      reverse=True)[:limit]
    direct = search(database, "testo", mode="semantic", encoder=encoder, limit=limit)
    joined = search(database, "testo", mode="semantic", encoder=encoder, limit=limit, source="Test")
    assert direct == joined
    assert [(row["similarity"], row["id"]) for row in direct] == [
        (similarity(identifier), identifier) for identifier in expected
    ]


def test_embedding_fetch_batches_preserve_encoding_groups_and_resume(tmp_path, monkeypatch):
    database = tmp_path / "search.sqlite"
    with dataset.open_index(database) as db:
        db.executemany(
            "INSERT INTO chunks (id,document_urn,anchor,title,text,sha256,record,temporal_known) "
            "VALUES (?,'urn:test','art-1','Titolo',?,'original','{}',0)",
            [(str(index), f"testo {index}") for index in range(9)],
        )

    encoder = FakeEncoder()
    encode = encoder.encode
    batches = []

    def record_batch(rows):
        batches.append([row["id"] for row in rows])
        if len(batches) == 4:
            raise RuntimeError("interrupted")
        return encode(rows)

    monkeypatch.setattr(encoder, "encode", record_batch)
    with pytest.raises(RuntimeError, match="interrupted"):
        build_embeddings(database, encoder, 2, fetch_batch_size=5)
    assert batches == [["0", "1"], ["2", "3"], ["4", "5"], ["6", "7"]]
    with sqlite3.connect(database) as db:
        checkpoint = db.execute("SELECT chunk_id,vector FROM embeddings ORDER BY chunk_id").fetchall()
        assert [row[0] for row in checkpoint] == ["0", "1", "2", "3"]
        assert db.execute("SELECT 1 FROM index_meta WHERE key='active_model'").fetchone() is None

    resumed = build_embeddings(database, encoder, batch_size=2, fetch_batch_size=3)
    assert resumed["complete"] and resumed["encoded"] == 5
    assert batches[4:] == [["4", "5"], ["6", "7"], ["8"]]
    with sqlite3.connect(database) as db:
        assert db.execute(
            "SELECT chunk_id,vector FROM embeddings ORDER BY chunk_id LIMIT 4",
        ).fetchall() == checkpoint
        db.execute("UPDATE chunks SET text='omicidio', sha256='changed' WHERE id='4'")
        db.execute("DELETE FROM chunks WHERE id='8'")
    updated = build_embeddings(database, encoder, batch_size=3, fetch_batch_size=1)
    assert updated["complete"] and updated["encoded"] == 1 and updated["vectors"] == 8
    assert updated["model_key"] == resumed["model_key"] and batches[-1] == ["4"]
    assert build_embeddings(database, encoder)["encoded"] == 0
    with pytest.raises(ValueError, match="fetch_batch_size must be positive"):
        build_embeddings(database, encoder, fetch_batch_size=0)


def test_benchmark_rejects_missing_qrels_and_scores_real_targets(tmp_path):
    source = snapshot(tmp_path / "source")
    prepare_dataset(source, tmp_path / "dataset")
    database = tmp_path / "dataset" / "search.sqlite"
    questions = tmp_path / "questions.jsonl"
    question = {"id": "civil", "query": "capacità giuridica",
                "relevant": [{"urn": "urn:nir:stato:regio.decreto:1942-03-16;262", "anchor": "art-1"}]}
    questions.write_text(json.dumps(question) + "\n")
    assert evaluate(database, questions, mode="lexical")["hit_rate"] == 1
    question["relevant"][0]["anchor"] = "missing"
    questions.write_text(json.dumps(question) + "\n")
    with pytest.raises(ValueError, match="target missing"):
        evaluate(database, questions, mode="lexical")


@pytest.mark.parametrize("mode", ["semantic", "hybrid"])
def test_benchmark_reuses_encoder_and_scans_once_per_date(tmp_path, monkeypatch, mode):
    source = snapshot(tmp_path / "source")
    destination = tmp_path / "dataset"
    prepare_dataset(source, destination, index_only=True)
    database = destination / "search.sqlite"
    encoder = FakeEncoder()
    build_embeddings(database, encoder)
    questions = tmp_path / "questions.jsonl"
    rows = [
        {"id": str(index), "query": query, "vigente_al": date}
        for index, (query, date) in enumerate([
            ("capacità", None), ("omicidio", None),
            ("abrogato", "2021-01-01"), ("capacità", "2021-01-01"),
            ("abrogato", "2023-01-01"),
        ])
    ]
    questions.write_text("".join(json.dumps(row) + "\n" for row in rows))
    expected = [
        [{"id": hit["id"], "similarity": hit["similarity"]} for hit in search(
            database, row["query"], mode=mode, vigente_al=row["vigente_al"], encoder=encoder,
        )]
        for row in rows
    ]
    loads = []
    statements = []

    def load_encoder(*args, **kwargs):
        loads.append(args)
        return encoder

    @contextmanager
    def trace_search(path):
        with dataset.open_index(path) as db:
            db.set_trace_callback(statements.append)
            yield db

    monkeypatch.setattr(retrieval, "Encoder", load_encoder)
    monkeypatch.setattr(retrieval, "open_index", trace_search)
    details = evaluate(database, questions, mode=mode)["details"]
    assert [detail["results"] for detail in details] == expected
    assert len(loads) == 1
    assert sum("SELECT chunk_id,vector FROM" in sql for sql in statements) == 1
    assert sum("SELECT c.id,e.vector FROM" in sql for sql in statements) == 2

    with sqlite3.connect(database) as db:
        db.execute("DELETE FROM embeddings WHERE chunk_id=(SELECT min(chunk_id) FROM embeddings)")
    with pytest.raises(ValueError, match="incomplete or stale"):
        evaluate(database, questions, mode=mode)


def test_freshness_preserves_unknown_previous_refresh_and_flags_individual_fallbacks(tmp_path):
    report = ConversionReport(collections={"Frozen": {}, "Fresh": {}})
    manifest = write_indexes(tmp_path, [], report, 2, 2, fallbacks=[
        {"collection": "Frozen", "acts": 1},
        {"collection": "Fresh", "urn": "urn:test", "acts": 1},
    ])
    assert manifest["collection_status"]["Frozen"]["last_successful_refresh"] is None
    assert manifest["collection_status"]["Fresh"]["preserved_documents"] == 1


def test_reproducible_sample_keeps_known_validity_and_refuses_overwrite(tmp_path):
    from italia_corpus.dataset import prepare_benchmark_sample

    source = snapshot(tmp_path / "source")
    questions = tmp_path / "questions.jsonl"
    questions.write_text(json.dumps({"id": "historical", "query": "Testo abrogato", "relevant": [
        {"urn": "urn:nir:stato:legge:2020-01-01;9", "anchor": "art-1"},
    ]}) + "\n")
    destination = tmp_path / "sample"
    assert prepare_benchmark_sample(source, questions, destination)["target_acts"] == 1
    assert 'data-valid-to="2022-01-01"' in (destination / "atti/020G0009.md").read_text()
    with pytest.raises(ValueError, match="must not exist"):
        prepare_benchmark_sample(source, questions, destination)


@pytest.mark.parametrize(("model", "dimensions", "key"), [
    (E5, 384, "2aff4bec2488a0c28cebc24397bbd94c8fe058b909ebc5ee61dc0a69bf27f9eb"),
    (GEMMA, 256, "db902cf6cf04d7fc9610cff24cbb149765abe183db43d768401cc17b9aa56fd0"),
])
def test_embedding_config_and_model_key_are_stable(monkeypatch, tmp_path, model, dimensions, key):
    monkeypatch.setitem(sys.modules, "torch", SimpleNamespace(
        cuda=SimpleNamespace(is_available=lambda: False), float32="float32",
        set_num_threads=lambda count: None,
    ))
    monkeypatch.setitem(sys.modules, "huggingface_hub", SimpleNamespace(HfApi=None))
    monkeypatch.setitem(sys.modules, "sentence_transformers", SimpleNamespace(
        SentenceTransformer=lambda *args, **kwargs: None,
    ))
    encoder = Encoder(model, "a" * 40, dimensions)
    expected = {"model": model, "revision": "a" * 40, "dimensions": dimensions,
                "dtype": "float32", "normalize": True, "prompt_version": 1}
    if model == E5:
        expected["long_passages"] = "character_weighted_windows_v1"
    assert encoder.config == expected
    database = tmp_path / "search.sqlite"
    assert build_embeddings(database, encoder)["model_key"] == key
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT * FROM embedding_models").fetchall() == [
            (key, json.dumps(expected, sort_keys=True)),
        ]


@pytest.mark.parametrize("precision", ["float16", "bfloat16"])
def test_encoder_precision_and_batch_size_are_opt_in(monkeypatch, tmp_path, precision):
    np = pytest.importorskip("numpy")
    loads = []
    batches = []
    threads = []

    class Model:
        max_seq_length = 512

        def __init__(self, *args, **kwargs):
            loads.append(kwargs)

        def tokenizer(self, texts, **kwargs):
            return {"length": [len(text) for text in texts]}

        def encode(self, texts, *, batch_size, **kwargs):
            batches.append(batch_size)
            return np.ones((len(texts), 384), dtype=np.float16)

    monkeypatch.delenv("WORKER_PROCESSES", raising=False)
    monkeypatch.setitem(sys.modules, "torch", SimpleNamespace(
        cuda=SimpleNamespace(is_available=lambda: True), float32="torch.float32",
        float16="torch.float16", bfloat16="torch.bfloat16", set_num_threads=threads.append,
    ))
    monkeypatch.setitem(sys.modules, "huggingface_hub", SimpleNamespace(HfApi=None))
    monkeypatch.setitem(sys.modules, "sentence_transformers", SimpleNamespace(SentenceTransformer=Model))
    database = tmp_path / "search.sqlite"
    with dataset.open_index(database) as db:
        db.execute("""
            INSERT INTO chunks (id,document_urn,anchor,title,text,sha256,record,temporal_known)
            VALUES ('first','urn:test','art-1','Titolo','testo','hash','{}',0)
        """)

    default = Encoder(E5, "a" * 40, inference_batch_size=16)
    reduced = Encoder(E5, "a" * 40, precision=precision)
    batched = Encoder(E5, "a" * 40, precision=precision, inference_batch_size=128)
    assert not threads
    assert [load["device"] for load in loads] == ["cuda"] * 3
    assert [load["model_kwargs"]["dtype"] for load in loads] == [
        "torch.float32", f"torch.{precision}", f"torch.{precision}",
    ]
    assert reduced.config == default.config | {"precision": precision}
    assert batched.config == reduced.config | {"inference_batch_size": 128}
    assert default.encode(["testo"]).dtype == batched.encode(["testo"]).dtype == np.float32
    assert batches == [16, 128]
    keys = [build_embeddings(database, encoder)["model_key"] for encoder in (default, reduced, batched)]
    assert keys[0] == "2aff4bec2488a0c28cebc24397bbd94c8fe058b909ebc5ee61dc0a69bf27f9eb"
    assert len(set(keys)) == 3
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT DISTINCT length(vector) FROM embeddings").fetchall() == [(384 * 4,)]
    with pytest.raises(ValueError, match="query encoder does not match"):
        search(database, "testo", mode="semantic", model_key=keys[-1], encoder=default)
    assert search(database, "testo", mode="semantic", model_key=keys[-1])
    assert batches[-1] == 128
    with pytest.raises(ValueError, match="precision must be"):
        Encoder(E5, "a" * 40, precision="int8")
    with pytest.raises(ValueError, match="inference_batch_size must be positive"):
        Encoder(E5, "a" * 40, inference_batch_size=0)


def test_batched_window_lengths_preserve_scalar_splitting_and_vectors():
    np = pytest.importorskip("numpy")

    class Model:
        max_seq_length = 40

        def __init__(self):
            self.received = []
            self.tokenized = []

        def tokenizer(self, texts, *, truncation, return_length, add_special_tokens=True):
            assert not truncation and return_length and add_special_tokens
            if isinstance(texts, str):
                return {"length": [len(texts) + 2]}
            self.tokenized.append(texts)
            return {"length": [len(text) + 2 for text in texts]}

        def encode(self, texts, *, batch_size, **kwargs):
            assert batch_size == 16
            self.received = texts
            assert all(len(text) + 2 <= self.max_seq_length for text in texts)
            return np.array([list(hashlib.sha256(text.encode()).digest()[:3])
                             for text in texts], dtype=np.float32)

    encoder = Encoder.__new__(Encoder)
    encoder.config = {"model": E5, "dimensions": 3}
    encoder.model = Model()
    inputs = ["Titolo\n" + "parola lunga " * 30, "none\nbreve", "none\n" + "à" * 71]
    rows = [{"title": "Titolo", "text": inputs[0].removeprefix("Titolo\n")}, "breve",
            {"title": "", "text": "à" * 71}]
    expected_windows = []
    expected = np.zeros((len(rows), 3), dtype=np.float32)
    for owner, content in enumerate(inputs):
        pending = ["passage: " + content]
        windows = []
        while pending:
            value = pending.pop()
            length = encoder.model.tokenizer(value, truncation=False, return_length=True)["length"][0]
            if length <= encoder.model.max_seq_length:
                windows.append(value)
                continue
            content = value.removeprefix("passage: ")
            midpoint = content.rfind(" ", 0, len(content) // 2)
            if midpoint <= 0:
                midpoint = len(content) // 2
            pending.extend(["passage: " + content[midpoint:], "passage: " + content[:midpoint]])
        expected_windows.extend(windows)
        for value, vector in zip(windows, encoder.model.encode(windows, batch_size=16), strict=True):
            expected[owner] += len(value) * vector
    expected /= np.linalg.norm(expected, axis=1, keepdims=True)

    vectors = encoder.encode(rows)
    assert encoder.model.received == expected_windows
    assert encoder.model.tokenized[0] == ["passage: " + content for content in inputs]
    assert len(encoder.model.tokenized) < len(expected_windows)
    assert vectors.dtype == np.float32
    assert vectors.tobytes() == expected.tobytes()
    assert np.allclose(np.linalg.norm(vectors, axis=1), 1.)

    with pytest.raises(ValueError, match="input exceeds"):
        encoder.encode(["parola " * 30], query=True)
    encoder.config["model"] = GEMMA
    with pytest.raises(ValueError, match="input exceeds"):
        encoder.encode(["parola " * 30])
    with pytest.raises(ValueError, match="input exceeds"):
        encoder.encode(["parola " * 30], query=True)


def test_duplicate_original_is_deduplicated_and_conflicting_text_is_rejected(tmp_path):
    source = snapshot(tmp_path / "source")
    originals = source / "originals"
    originals.mkdir()
    raw = (source / "atti/042U0262.md").read_text()
    (originals / "copy.md").write_text(raw)
    destination = tmp_path / "dataset"
    assert prepare_dataset(source, destination)["documents"] == len(list((source / "atti").glob("*.md")))
    previous = (destination / "documents.jsonl").read_bytes()
    (originals / "copy.md").write_text(raw.replace("si acquista", "TESTO DIFFERENTE"))
    with pytest.raises(ValueError, match="conflicting representations"):
        prepare_dataset(source, destination)
    assert (destination / "documents.jsonl").read_bytes() == previous


def test_unknown_start_never_overrides_a_known_end(tmp_path):
    source = snapshot(tmp_path / "source")
    path = source / "atti/020G0009.md"
    path.write_text(path.read_text().replace(' data-valid-from="2020-01-01"', ''))
    destination = tmp_path / "dataset"
    prepare_dataset(source, destination)
    db = destination / "search.sqlite"
    assert search(db, "abrogato", mode="lexical", vigente_al="2021-01-01", include_unknown=True)
    assert not search(db, "abrogato", mode="lexical", vigente_al="2023-01-01", include_unknown=True)


def test_lexical_terms_filters_italian_stopwords_deduplicates_and_keeps_fallbacks():
    def tokenize(query: str) -> list[str]:
        return retrieval._lexical_terms(re.findall(r"\w+", query, flags=re.UNICODE))

    assert tokenize("termini di conclusione del procedimento amministrativo") == [
        "termini", "conclusione", "procedimento", "amministrativo",
    ]
    assert tokenize("Quali lavori rientrano nell’attività edilizia libera?") == [
        "lavori", "rientrano", "attività", "edilizia", "libera",
    ]
    assert tokenize("art. 2 l. 241/1990") == ["art", "2", "241", "1990"]
    assert tokenize("d.lgs. 165/2001") == ["lgs", "165", "2001"]
    assert tokenize("capacità") == ["capacità"]
    assert tokenize("di del della di") == ["di", "del", "della"]
    repeated = "di " + " ".join(f"termine{index}" for index in range(70)) + " TERMINE0"
    terms = tokenize(repeated)
    assert len(terms) == 64
    assert terms[0] == "termine0" and terms[-1] == "termine63"


def test_lexical_search_uses_rank_ordered_fts_scan_and_handles_edge_cases(tmp_path, monkeypatch):
    source = snapshot(tmp_path / "source")
    destination = tmp_path / "dataset"
    database = destination / "search.sqlite"
    prepare_dataset(source, destination, index_only=True)
    with dataset.open_index(database) as db:
        db.execute(
            "INSERT INTO chunks_fts(id,title,text) VALUES ('ref-241','Legge 241 1990',"
            "'Art. 2 l. 241/1990 termini di conclusione del procedimento amministrativo')"
        )
        db.execute(
            "INSERT INTO chunks (id,document_urn,anchor,title,text,sha256,record,temporal_known,"
            "fonte,tipo) VALUES ('ref-241','urn:nir:stato:legge:1990-08-07;241','art-2',"
            "'Legge 241 1990','Art. 2 l. 241/1990 termini di conclusione del procedimento "
            "amministrativo','hash-ref',?,0,'Normattiva','LEGGE')",
            (json.dumps({"id": "ref-241", "document_urn": "urn:nir:stato:legge:1990-08-07;241",
                         "anchor": "art-2"}),),
        )
    encoder = FakeEncoder()
    assert build_embeddings(database, encoder)["complete"]

    traced: list[tuple[str, list[str]]] = []

    @contextmanager
    def trace_search(path):
        captured: list[str] = []
        with dataset.open_index(path) as db:
            db.set_trace_callback(captured.append)
            yield db
            db.set_trace_callback(None)
            for sql in captured:
                if "chunks_fts MATCH" in sql:
                    plan = [row[3] for row in db.execute("EXPLAIN QUERY PLAN " + sql)]
                    traced.append((sql, plan))

    monkeypatch.setattr(retrieval, "open_index", trace_search)

    unfiltered = search(
        database, "la capacità di giuridica", mode="lexical", limit=2,
    )
    assert unfiltered and unfiltered[0]["document_urn"].endswith("1942-03-16;262")
    sql, plan = traced[-1]
    assert "JOIN chunks" not in sql
    assert "LIMIT 2" in sql
    assert any("chunks_fts VIRTUAL TABLE INDEX 32:" in step for step in plan)
    assert not any("TEMP B-TREE" in step for step in plan)

    traced.clear()
    filtered = search(
        database, "art. 2 l. 241/1990", mode="lexical", limit=2,
        source="Normattiva", tipo="LEGGE",
    )
    assert filtered and filtered[0]["id"] == "ref-241"
    assert all(row.get("fonte", "Normattiva") == "Normattiva" for row in filtered)
    sql, plan = traced[-1]
    assert "JOIN chunks" in sql
    assert any("VIRTUAL TABLE INDEX 32:" in step for step in plan)
    assert not any("TEMP B-TREE" in step for step in plan)

    stopwords_only = search(database, "di del la", mode="lexical", limit=3)
    assert stopwords_only

    traced.clear()
    hybrid = search(database, "la capacità giuridica", mode="hybrid", limit=2, encoder=encoder)
    assert hybrid and any(row["document_urn"].endswith("1942-03-16;262") for row in hybrid)
    sql, plan = traced[-1]
    assert "LIMIT 100" in sql
    assert any("VIRTUAL TABLE INDEX 32:" in step for step in plan)


def test_retrieval_stem_expansion_citation_boost_or_fallback_float16_and_weighted_rrf(
    tmp_path, monkeypatch,
):
    source = snapshot(tmp_path / "source")
    destination = tmp_path / "dataset"
    database = destination / "search.sqlite"
    prepare_dataset(source, destination, index_only=True)
    with dataset.open_index(database) as db:
        entries = [
            (
                "cp-575", "urn:nir:stato:regio.decreto:1930-10-19;1398", "art-575",
                "REGIO DECRETO · 1398 · 1930-10-19 · Codice penale",
                "## Art. 575 — Omicidio\n\nChiunque cagiona la morte di un uomo è punito.",
            ),
            (
                "proc-241", "urn:nir:stato:legge:1990-08-07;241", "art-2",
                "LEGGE · 241 · 1990-08-07 · Procedimento amministrativo",
                "## Art. 2\n\nI procedimenti amministrativi si concludono entro trenta giorni.",
            ),
        ]
        for cid, urn, anchor, title, text in entries:
            db.execute("INSERT INTO chunks_fts(id,title,text) VALUES (?,?,?)", (cid, title, text))
            db.execute(
                "INSERT INTO chunks(id,document_urn,anchor,title,text,sha256,record,temporal_known,"
                "fonte,tipo) VALUES (?,?,?,?,?,?,?,0,'Normattiva','LEGGE')",
                (cid, urn, anchor, title, text, f"sha-{cid}",
                 json.dumps({
                     "id": cid, "document_urn": urn, "anchor": anchor,
                     "version": 1, "part": 0, "kind": "article",
                 })),
            )

    # Italian morphological stem expansion: singular query matches plural "procedimenti".
    plural_hits = search(database, "procedimento amministrativo", mode="lexical", limit=3)
    assert plural_hits and plural_hits[0]["id"] == "proc-241"

    # Explicit legal citation boost: "art. 575 c.p." surfaces cp-575 first.
    cited = search(database, "art. 575 c.p.", mode="lexical", limit=3)
    assert cited and cited[0]["id"] == "cp-575"

    # Two-tier AND -> OR fallback when one extra term is absent, still with rank index scan.
    plans: list[list[str]] = []

    @contextmanager
    def trace(path):
        captured: list[str] = []
        with dataset.open_index(path) as db:
            db.set_trace_callback(captured.append)
            yield db
            db.set_trace_callback(None)
            for sql in captured:
                if "chunks_fts MATCH" in sql:
                    plans.append([row[3] for row in db.execute("EXPLAIN QUERY PLAN " + sql)])

    monkeypatch.setattr(retrieval, "open_index", trace)
    fallback = search(database, "omicidio inesistentezzz", mode="lexical", limit=3)
    assert fallback and fallback[0]["id"] == "cp-575"
    assert plans and all(any("VIRTUAL TABLE INDEX 32:" in s for s in p) for p in plans)
    assert all(not any("TEMP B-TREE" in s for s in p) for p in plans)

    # Weighted hybrid RRF favors semantic channel over lexical on tied rank 1.
    with dataset.open_index(database) as db:
        fused = retrieval._fuse(
            db,
            ["proc-241", "cp-575"],
            [(0.9, "cp-575"), (0.5, "proc-241")],
            limit=2,
        )
    assert [row["id"] for row in fused] == ["cp-575", "proc-241"]

    # Opt-in float16 storage halves vector byte size while keeping default float32 key unchanged.
    class HalfFakeEncoder(FakeEncoder):
        config = {**FakeEncoder.config, "dtype": "float16"}

    f32 = FakeEncoder()
    f16 = HalfFakeEncoder()
    res32 = build_embeddings(database, f32)
    res16 = build_embeddings(database, f16)
    assert res32["complete"] and res16["complete"]
    f32_key = res32["model_key"]
    f16_key = res16["model_key"]
    assert f32_key != f16_key
    with sqlite3.connect(database) as db:
        sizes = dict(
            db.execute(
                "SELECT model_key, length(vector) FROM embeddings GROUP BY model_key"
            ).fetchall()
        )
    assert sizes[f16_key] == sizes[f32_key] // 2
    sem_f16 = search(database, "capacità giuridica", mode="semantic", limit=2, encoder=f16)
    assert sem_f16 and any(r["document_urn"].endswith("1942-03-16;262") for r in sem_f16)


@pytest.mark.parametrize("version, expected", [
    (None, "2000-01-02"), ("2000-01-02", "2000-01-02"), ("2024-01-01", None),
])
def test_article_validity_precedence_in_both_chunk_formats(version, expected):
    document = {
        "urn": "urn:test", "entrata_in_vigore": "2000-01-02", "versione_data": version,
        "text": (
            '<a id="a" data-akn-name="article"></a>\n## Art. 1\nTesto.\n'
            '<a id="b" data-akn-name="article"></a>\n## Art. 2\nTesto.\n'
            '<a id="c" data-akn-name="article" data-valid-from="2019-01-01"></a>\n## Art. 3\nTesto.'
        ),
    }
    history = {("urn:test", a): ("2002-01-01", "2010-01-01") for a in ("b", "c")}
    chunks = list(chunk_records(document, article_validity=history))
    columns = {key: [] for key in (*dataset.DOCUMENT_FIELDS, *dataset.CHUNK_FIELDS)}
    total, known, _ = dataset.append_chunks_columnar(columns, document, article_validity=history)
    assert (total, known) == (3, 2 + bool(expected))
    assert columns["valid_from"] == [expected, "2002-01-01", "2019-01-01"]
    assert columns["valid_to"] == [None, "2010-01-01", None]
    assert columns["temporal_known"] == [bool(expected), True, True]
    for key in ("valid_from", "valid_to", "temporal_known"):
        assert columns[key] == [chunk[key] for chunk in chunks]

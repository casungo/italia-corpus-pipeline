import json
import sqlite3
from contextlib import contextmanager
from dataclasses import replace
from pathlib import Path

import pytest

from italia_corpus import dataset
from italia_corpus.akn import akn_xml_to_markdown
from italia_corpus.converter import (
    ConversionReport, discover_candidate, discover_candidates, render_candidates, select_canonical,
)
from italia_corpus.dataset import chunk_records, prepare_dataset
from italia_corpus.retrieval import build_embeddings, evaluate, search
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


def test_e5_windows_cover_the_entire_input_without_truncation():
    from italia_corpus.retrieval import Encoder, E5
    np = pytest.importorskip("numpy")

    class Model:
        max_seq_length = 40
        received = []

        def tokenizer(self, text, **kwargs):
            return {"length": len(text)}

        def encode(self, texts, **kwargs):
            self.received.extend(texts)
            assert all(len(text) <= self.max_seq_length for text in texts)
            return np.array([[1., 2., 3.]] * len(texts), dtype=np.float32)

    encoder = Encoder.__new__(Encoder)
    encoder.config = {"model": E5, "dimensions": 3}
    encoder.model = Model()
    text = "parola lunga " * 30
    vectors = encoder.encode([{"title": "Titolo", "text": text}])
    reconstructed = "".join(value.removeprefix("passage: ") for value in encoder.model.received)
    assert reconstructed == "Titolo\n" + text
    assert vectors.shape == (1, 3) and np.isclose(np.linalg.norm(vectors[0]), 1.)
    with pytest.raises(ValueError, match="input exceeds"):
        encoder.encode([text], query=True)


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

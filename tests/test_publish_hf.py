import hashlib
import json
import sqlite3
import sys
import xml.etree.ElementTree as ET
from pathlib import Path
from types import ModuleType, SimpleNamespace
from unittest.mock import Mock

import pytest

from italia_corpus.source_conditions import SOURCE_CONDITIONS_BYTES

from italia_corpus import cli, hf_publish
from italia_corpus.supplemental import _akn_document

MARKDOWN = """---
urn: urn:nir:stato:legge:2026-01-01;1
titolo: "Legge di prova"
---
<a id="art-1" data-akn-name="article" data-valid-from="2026-01-01"></a>
## Art. 1

Il testo della legge.
"""


@pytest.fixture
def snapshot(tmp_path):
    source = tmp_path / "source"
    (source / "atti").mkdir(parents=True)
    (source / "atti" / "legge.md").write_text(MARKDOWN)
    (source / "originals").mkdir()
    (source / "originals" / "excluded.md").write_text("Not a canonical snapshot act")
    (source / "manifest.json").write_text('{"coverage_date":"2026-12-11"}')
    return source


@pytest.fixture
def archive(tmp_path):
    source = tmp_path / "archive"
    (source / "xml").mkdir(parents=True)
    db = source / "archive.sqlite"
    with sqlite3.connect(db) as connection:
        connection.execute("CREATE TABLE acts (url TEXT, status TEXT, record TEXT)")
        for series, code, status, articles in [
            ("sg", "1", "complete", ["Testo pubblicato."]),
            ("s1", "2", "complete", ["Testo della Corte."]),
            ("s2", "3", "complete", ["Testo europeo."]),
            ("s3", "4", "complete", ["Testo regionale."]),
            ("s4", "5", "complete", ["Testo di un concorso."]),
            ("sg", "6", "complete", []),
            ("sg", "7", "failed", ["Testo non acquisito."]),
        ]:
            fields = {
                "urn": f"urn:gu:{series}:2026-01-01;{code}", "code": code, "type": "LEGGE",
                "number": code, "title": "Atto di prova", "date": "2026-01-01",
                "publication_date": "2026-01-01", "publisher": "Gazzetta Ufficiale",
                "url": f"https://www.gazzettaufficiale.it/atto/{code}",
                "acquired_at": "2026-01-03T00:00:00+00:00",
            }
            root = _akn_document(fields, [(str(i), text) for i, text in enumerate(articles, 1)])
            path = source / "xml" / f"{code}.xml"
            ET.ElementTree(root).write(path, encoding="utf-8")
            record = fields | {
                "path": path.relative_to(source).as_posix(), "series": series,
                "articles": len(articles), "text_complete": code != "2",
                "xml_sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
            }
            connection.execute("INSERT INTO acts VALUES (?,?,?)",
                               (fields["url"], status, json.dumps(record)))
            if code == "1":
                obsolete = record | {"xml_sha256": "0" * 64}
                connection.execute("INSERT INTO acts VALUES (?,'complete',?)",
                                   ("an older catalog URL", json.dumps(obsolete)))
    return source


def test_dry_run_stages_two_loadable_configs_without_touching_hub(
    snapshot, archive, tmp_path, monkeypatch, capsys,
):
    import pyarrow.parquet as pq

    monkeypatch.setitem(sys.modules, "huggingface_hub", None)
    monkeypatch.setenv("HF_TOKEN_FILE", str(tmp_path / "missing-secret"))
    monkeypatch.setenv("HF_DATASET_REPO", "owner/dataset")
    destination = tmp_path / "stage"
    destination.mkdir()
    assert cli.main(["publish-hf", str(destination), "--normattiva", str(snapshot),
                     "--gazzetta", str(archive), "--dry-run"]) == 0
    result = json.loads(capsys.readouterr().out)
    assert set(result["configs"]) == {"normattiva", "gazzetta"}
    assert "commit_url" not in result
    assert sorted(p.name for p in destination.iterdir()) == [
        "README.md", "SOURCE_CONDITIONS.md", "gazzetta", "normattiva",
    ]
    assert (destination / "SOURCE_CONDITIONS.md").read_bytes() == SOURCE_CONDITIONS_BYTES
    for source in (b"Normattiva", b"Gazzetta Ufficiale", b"EUR-Lex"):
        assert source in SOURCE_CONDITIONS_BYTES
    card = (destination / "README.md").read_text()
    for config in ("normattiva", "gazzetta"):
        assert f"config_name: {config}" in card
        splits = [pq.read_table(destination / config / f"{split}.parquet")
                  for split in ("documents", "chunks")]
        assert splits[0].schema == splits[1].schema
        assert {file.name for file in (destination / config).iterdir()} == {
            "documents.parquet", "chunks.parquet", "dataset.json",
        }
        documents, chunks = (table.to_pylist() for table in splits)
        metadata = json.loads((destination / config / "dataset.json").read_text())
        assert metadata["documents"] == len(documents)
        assert metadata["chunks"] == len(chunks)
        assert all(row["id"] is None for row in documents)
        assert {row["urn"] for row in documents} == {row["document_urn"] for row in chunks}
        assert all(row["fonte_url"] and row["sha256"] for row in documents)
        assert all(row["source_sha256"] and row["anchor"] for row in chunks)
        if config == "normattiva":
            assert len(documents) == 1
            assert chunks[0]["valid_from"] == "2026-01-01"
            assert documents[0]["snapshot_date"] == "2026-12-11"
            assert metadata["provenance"]["manifest_sha256"]
        else:
            assert sorted(row["collections"][0] for row in documents) == ["s1", "s2", "s3", "sg"]
            assert all(row["fonte"] == "Gazzetta Ufficiale" for row in documents)
            assert all(row["acquisito_il"] and row["fonte_versione"] for row in documents)
            assert sum(row["text_complete"] is False for row in documents) == 1
            assert all(row["valid_from"] is None for row in chunks)
        assert all(f"path: {config}/{split}.parquet" in card for split in ("documents", "chunks"))
    assert "license: other" in card and "non-authentic" in card
    assert "Unione europea issues on Gazzetta Ufficiale are graphical-only" in card
    assert "EU legislation is in the `eurlex` config" in card


def test_corrupt_archive_never_yields_a_partial_stage(snapshot, archive, tmp_path):
    (archive / "xml/2.xml").write_text("corrupt")
    destination = tmp_path / "stage"
    with pytest.raises(ValueError, match="archived checksum"):
        hf_publish.stage_hf(destination, snapshot=snapshot, gazzetta_archive=archive)
    assert not destination.exists()
    assert not list(tmp_path.glob(".hf-stage-*"))


@pytest.mark.parametrize("schema", ["legacy", "indexed", "partially_backfilled"])
def test_gazzetta_export_accepts_legacy_and_indexed_act_tables(archive, monkeypatch, schema):
    connect = sqlite3.connect
    with connect(archive / "archive.sqlite") as db:
        if schema != "legacy":
            db.executescript("""
                ALTER TABLE acts ADD COLUMN series TEXT;
                ALTER TABLE acts ADD COLUMN urn TEXT;
                ALTER TABLE acts ADD COLUMN articles INTEGER;
                ALTER TABLE acts ADD COLUMN source_id TEXT;
                CREATE INDEX acts_series ON acts(status, series, urn);
                UPDATE acts SET series=json_extract(record, '$.series'),
                    urn=json_extract(record, '$.urn'), articles=json_extract(record, '$.articles');
            """)
        if schema == "partially_backfilled":
            db.execute("UPDATE acts SET series=NULL WHERE series='s3'")
    queries = []

    def trace(*args, **kwargs):
        connection = connect(*args, **kwargs)
        connection.set_trace_callback(queries.append)
        return connection

    monkeypatch.setattr(sqlite3, "connect", trace)
    records = list(hf_publish.gazzetta_records(archive))
    assert [row["collections"] for row in records] == [["s1"], ["s2"], ["s3"], ["sg"]]
    query = next(sql for sql in queries if "SELECT record" in sql)
    assert ("json_extract" not in query) is (schema == "indexed")


def test_existing_stage_is_preserved_and_empty_export_is_rejected(tmp_path):
    snapshot = tmp_path / "source"
    (snapshot / "atti").mkdir(parents=True)
    destination = tmp_path / "stage"
    with pytest.raises(ValueError, match="Empty or invalid Parquet"):
        hf_publish.stage_hf(destination, snapshot=snapshot)
    assert not destination.exists()
    destination.mkdir()
    existing = destination / "README.md"
    existing.write_text("Existing stage")
    with pytest.raises(ValueError, match="destination must be empty"):
        hf_publish.stage_hf(destination, snapshot=snapshot)
    assert existing.read_text() == "Existing stage"


@pytest.fixture
def hub(monkeypatch):
    fake = ModuleType("huggingface_hub")
    errors = ModuleType("huggingface_hub.errors")
    errors.HfHubHTTPError = type("HfHubHTTPError", (Exception,), {})
    errors.RepositoryNotFoundError = type("RepositoryNotFoundError", (errors.HfHubHTTPError,), {})
    fake.HfApi = Mock()
    fake.CommitOperationAdd = SimpleNamespace
    monkeypatch.setitem(sys.modules, "huggingface_hub", fake)
    monkeypatch.setitem(sys.modules, "huggingface_hub.errors", errors)
    return fake.HfApi, errors


def test_upload_uses_token_and_keeps_previously_published_config(snapshot, tmp_path, monkeypatch, hub):
    api_factory, _ = hub
    api = api_factory.return_value
    api.dataset_info.return_value = SimpleNamespace(sha="a" * 40, siblings=[
        SimpleNamespace(rfilename=f"gazzetta/{name}")
        for name in ("documents.parquet", "chunks.parquet", "dataset.json")
    ])
    api.create_commit.return_value = SimpleNamespace(commit_url="https://huggingface.co/commit")
    secret = tmp_path / "hf-token"
    secret.write_text(" test-file-token\n")
    monkeypatch.delenv("HF_TOKEN", raising=False)
    monkeypatch.setenv("HF_TOKEN_FILE", str(secret))
    stage = tmp_path / "stage"
    result = hf_publish.publish_hf(stage, snapshot=snapshot, repo_id="owner/dataset")
    api_factory.assert_called_once_with(token="test-file-token")
    assert result["commit_url"] == "https://huggingface.co/commit"
    commit = api.create_commit.call_args.kwargs
    assert commit["parent_commit"] == "a" * 40
    assert commit["repo_id"] == "owner/dataset"
    assert commit["repo_type"] == "dataset"
    operations = {op.path_in_repo: op.path_or_fileobj for op in commit["operations"]}
    assert set(operations) == {
        "README.md", "SOURCE_CONDITIONS.md", "normattiva/documents.parquet",
        "normattiva/chunks.parquet", "normattiva/dataset.json",
    }
    assert operations["normattiva/documents.parquet"].is_file()
    assert b"config_name: gazzetta" in operations["README.md"]
    assert "config_name: gazzetta" not in (stage / "README.md").read_text()
    api.create_repo.assert_not_called()


def test_upload_creates_missing_dataset_and_reports_http_failure(archive, tmp_path, hub):
    api_factory, errors = hub
    api = api_factory.return_value
    api.dataset_info.side_effect = [
        errors.RepositoryNotFoundError(), SimpleNamespace(sha="b" * 40, siblings=[]),
        SimpleNamespace(sha="c" * 40, siblings=[]),
    ]
    failure = errors.HfHubHTTPError("sensitive content")
    failure.response = SimpleNamespace(status_code=409)
    api.create_commit.side_effect = failure
    with pytest.raises(ValueError, match=r"^Hugging Face upload failed \(HTTP 409\)$"):
        hf_publish.publish_hf(tmp_path / "stage", gazzetta_archive=archive,
                              repo_id="owner/dataset", token="test-token")
    api.create_repo.assert_called_once_with("owner/dataset", repo_type="dataset", exist_ok=True)
    assert api.create_commit.call_count == 2
    assert (tmp_path / "stage/gazzetta/documents.parquet").is_file()


@pytest.mark.parametrize("status", [409, 412])
def test_upload_conflict_refreshes_revision_and_restores_gazzetta_on_card(
    snapshot, tmp_path, hub, status,
):
    api_factory, errors = hub
    api = api_factory.return_value
    api.dataset_info.side_effect = [
        SimpleNamespace(sha="a" * 40, siblings=[]),
        SimpleNamespace(sha="b" * 40, siblings=[
            SimpleNamespace(rfilename=f"gazzetta/{name}")
            for name in ("documents.parquet", "chunks.parquet", "dataset.json")
        ]),
    ]
    conflict = errors.HfHubHTTPError("another upload won")
    conflict.response = SimpleNamespace(status_code=status)
    api.create_commit.side_effect = [
        conflict, SimpleNamespace(commit_url="https://huggingface.co/commit")
    ]
    assert hf_publish.publish_hf(
        tmp_path / "stage", snapshot=snapshot, repo_id="owner/dataset", token="test-token",
    )["commit_url"] == "https://huggingface.co/commit"
    first, second = [call.kwargs for call in api.create_commit.call_args_list]
    assert (first["parent_commit"], second["parent_commit"]) == ("a" * 40, "b" * 40)
    first_card, second_card = [
        next(op.path_or_fileobj for op in call["operations"] if op.path_in_repo == "README.md")
        for call in (first, second)
    ]
    assert b"config_name: gazzetta" not in first_card
    assert b"config_name: gazzetta" in second_card
    assert b"config_name: normattiva" in second_card


def test_upload_http_error_without_response_keeps_stage_for_retry(snapshot, tmp_path, hub):
    api_factory, errors = hub
    api = api_factory.return_value
    api.dataset_info.return_value = SimpleNamespace(sha="a" * 40, siblings=[])
    error = errors.HfHubHTTPError("private response details")
    error.response = None
    api.create_commit.side_effect = error
    stage = tmp_path / "stage"
    with pytest.raises(ValueError, match=r"^Hugging Face upload failed$"):
        hf_publish.publish_hf(stage, snapshot=snapshot, repo_id="owner/dataset", token="test-token")
    assert (stage / "normattiva" / "chunks.parquet").is_file()
    assert api.create_commit.call_count == 1


def test_reuse_stage_checks_parquet_and_skips_export(snapshot, tmp_path, monkeypatch, hub):
    api_factory, _ = hub
    api = api_factory.return_value
    api.dataset_info.return_value = SimpleNamespace(sha="a" * 40, siblings=[])
    api.create_commit.return_value = SimpleNamespace(commit_url="https://huggingface.co/commit")
    stage = tmp_path / "stage"
    staged = hf_publish.stage_hf(stage, snapshot=snapshot)
    card = stage / "README.md"
    legacy = card.read_text().replace(
        "license_name: italia-corpus-source-conditions",
        "license_name: Normattiva and Gazzetta Ufficiale source conditions",
    ).replace("https://huggingface.co/datasets/casungo/italia-corpus/blob/main/", "")
    card.write_text(legacy + "tampered")
    with pytest.raises(hf_publish.InvalidHfStage, match="dataset card"):
        hf_publish._verify_stage(stage)
    card.write_text(legacy)
    monkeypatch.setattr(hf_publish, "stage_hf", lambda *_a, **_kw: pytest.fail("Rebuilt stage"))
    result = hf_publish.publish_hf(stage, reuse_stage=True, repo_id="owner/dataset", token="token")
    assert result["configs"] == staged
    ops = api.create_commit.call_args.kwargs["operations"]
    uploaded = next(op.path_or_fileobj for op in ops if op.path_in_repo == "README.md")
    assert b"license_name: italia-corpus-source-conditions" in uploaded
    assert (b"license_link: https://huggingface.co/datasets/owner/dataset/blob/main/"
            b"SOURCE_CONDITIONS.md") in uploaded
    assert result["commit_url"] == "https://huggingface.co/commit"
    (stage / "normattiva" / "chunks.parquet").write_bytes(b"corrupt")
    assert cli.main(["publish-hf", str(stage), "--reuse-stage", "--dry-run"]) == 3
    assert api.create_commit.call_count == 1


def test_verify_streams_release_checksums_and_accepts_default_download(tmp_path, monkeypatch):
    from italia_corpus import snapshot

    (tmp_path / "manifest.json").write_text(json.dumps({
        "schema_version": snapshot.SCHEMA_VERSION, "counts": {"acts": 0, "articles": 0},
    }))
    (tmp_path / "urn-index.json").write_text(json.dumps({
        "schema_version": snapshot.SCHEMA_VERSION, "documents": {}, "by_codice_redazionale": {},
    }))
    with sqlite3.connect(tmp_path / "corpus.sqlite") as db:
        db.executescript("CREATE TABLE documents (urn TEXT); CREATE TABLE articles (id TEXT);")
    download = cli.build_parser().parse_args(["download"])
    assert download.repo == "casungo/italia-corpus"
    assert download.assets == ["corpus.sqlite", "manifest.json", "urn-index.json", "SHA256SUMS"]
    files = download.assets[:-1]
    digest = snapshot.sha256_file
    checksums = [f"{digest(tmp_path / name)}  {name}\n" for name in files]
    sums = tmp_path / "SHA256SUMS"
    sums.write_text("".join(checksums) + f"{'0' * 64}  corpus.parquet\n")
    hashed = []

    def stream_hash(path):
        hashed.append(path.name)
        return digest(path)

    monkeypatch.setattr(snapshot, "sha256_file", stream_hash)
    monkeypatch.setattr(Path, "read_bytes", lambda self: pytest.fail(f"Read {self} into memory"))
    assert cli.main(["verify", str(tmp_path)]) == 0
    assert sorted(hashed) == sorted(files)  # Hash workers may start in any order.
    sums.write_text("".join(checksums[1:]))
    assert cli.main(["verify", str(tmp_path)]) == 1


def test_missing_hub_dependency_has_install_message(snapshot, tmp_path, monkeypatch):
    monkeypatch.setitem(sys.modules, "huggingface_hub", None)
    with pytest.raises(ValueError, match=r"italia-corpus\[hf\]"):
        hf_publish.publish_hf(tmp_path / "stage", snapshot=snapshot,
                              repo_id="owner/dataset", token="test-token")


def test_env_token_has_precedence_and_missing_file_has_clear_error(tmp_path, monkeypatch):
    monkeypatch.setenv("HF_TOKEN_FILE", str(tmp_path / "missing"))
    monkeypatch.setenv("HF_TOKEN", " env-token ")
    assert hf_publish.hf_token() == "env-token"
    monkeypatch.delenv("HF_TOKEN")
    with pytest.raises(ValueError, match="Cannot read HF_TOKEN_FILE"):
        hf_publish.hf_token()


def test_gazzetta_reconciles_overlap_against_normattiva_snapshot_and_reference(tmp_path, archive):
    import pyarrow.parquet as pq

    normattiva_snap = tmp_path / "normattiva-snap"
    (normattiva_snap / "atti").mkdir(parents=True)
    # Exact match for Gazzetta act code="1", publication_date="2026-01-01"
    (normattiva_snap / "atti" / "1.md").write_text("""---
urn: urn:nir:stato:legge:2026-01-01;1
codice_redazionale: 1
data_pubblicazione: 2026-01-01
fonte: Normattiva
titolo: "Legge coincidente"
---
<a id="art-1" data-akn-name="article" data-valid-from="2026-01-01"></a>
## Art. 1

Testo consolidato.
""")
    # Ambiguous match: two Normattiva URNs sharing (code="3", pub_date="2026-01-01")
    for idx in (1, 2):
        (normattiva_snap / "atti" / f"3-{idx}.md").write_text(f"""---
urn: urn:nir:stato:decreto:2026-01-01;3-{idx}
codice_redazionale: 3
data_pubblicazione: 2026-01-01
fonte: Normattiva
titolo: "Atto ambiguo {idx}"
---
<a id="art-1" data-akn-name="article" data-valid-from="2026-01-01"></a>
## Art. 1

Testo {idx}.
""")
    (normattiva_snap / "manifest.json").write_text('{"coverage_date":"2026-12-11"}')

    # Case 1: combined stage (--normattiva + --gazzetta)
    stage_both = tmp_path / "stage-both"
    hf_publish.stage_hf(stage_both, snapshot=normattiva_snap, gazzetta_archive=archive)
    gu_rows = {
        row["urn"]: row
        for row in pq.read_table(stage_both / "gazzetta" / "documents.parquet").to_pylist()
    }
    assert gu_rows["urn:gu:sg:2026-01-01;1"]["covered_by_normattiva"] is True
    assert gu_rows["urn:gu:sg:2026-01-01;1"]["canonical_urn"] == "urn:nir:stato:legge:2026-01-01;1"
    assert gu_rows["urn:gu:s1:2026-01-01;2"]["covered_by_normattiva"] is False
    assert gu_rows["urn:gu:s1:2026-01-01;2"]["canonical_urn"] == "urn:gu:s1:2026-01-01;2"
    assert gu_rows["urn:gu:s2:2026-01-01;3"]["covered_by_normattiva"] is True
    assert gu_rows["urn:gu:s2:2026-01-01;3"]["canonical_urn"] == "urn:gu:s2:2026-01-01;3"
    assert gu_rows["urn:gu:s3:2026-01-01;4"]["covered_by_normattiva"] is False
    gu_meta = json.loads((stage_both / "gazzetta" / "dataset.json").read_text())
    assert gu_meta["provenance"]["reconciled_against_normattiva"] is True
    assert gu_meta["provenance"]["covered_by_normattiva"] == 2
    assert gu_meta["provenance"]["gazzetta_only"] == 2
    assert gu_meta["provenance"]["ambiguous_matches"] == 1

    # Case 2: gazzetta-only export with --normattiva-reference
    stage_ref = tmp_path / "stage-ref"
    reference = tmp_path / "reference"
    hf_publish.export_normattiva_identities(normattiva_snap, reference)
    assert cli.main([
        "publish-hf", str(stage_ref), "--gazzetta", str(archive),
        "--normattiva-reference", str(reference), "--dry-run",
    ]) == 0
    assert not (stage_ref / "normattiva").exists()
    ref_rows = {
        row["urn"]: row
        for row in pq.read_table(stage_ref / "gazzetta" / "documents.parquet").to_pylist()
    }
    assert ref_rows["urn:gu:sg:2026-01-01;1"]["covered_by_normattiva"] is True
    assert ref_rows["urn:gu:sg:2026-01-01;1"]["canonical_urn"] == "urn:nir:stato:legge:2026-01-01;1"


def add_eurlex_act(eurlex_dir, code):
    from italia_corpus import eurlex_archive as el

    celex = f"32024{code}1689"
    (eurlex_dir / "xml" / code / "2024").mkdir(parents=True)
    xml_root = el._build_eurlex_akn(
        {
            "celex": celex, "urn": f"urn:eurlex:celex:{celex}",
            "type": "REGOLAMENTO UE", "number": "1689", "doc_date": "2024-06-13",
            "publication_date": "2024-07-12", "entry_into_force": "2024-08-01",
            "consolidated_date": "2024-08-01", "title": "AI Act",
            "url": "http://data.europa.eu/eli/reg/2024/1689/oj",
            "acquired_at": "2026-01-03T00:00:00+00:00",
        },
        [("1", "Oggetto del regolamento sull'intelligenza artificiale.")],
    )
    xml_path = eurlex_dir / "xml" / code / "2024" / f"{celex}.xml"
    ET.ElementTree(xml_root).write(xml_path, encoding="utf-8", xml_declaration=True)
    record = {
        "celex": celex, "urn": f"urn:eurlex:celex:{celex}",
        "doc_type": code, "year": 2024, "target_celex": f"02024{code}1689-20240801",
        "source_format": "V", "consolidated_date": "2024-08-01",
        "path": xml_path.relative_to(eurlex_dir).as_posix(),
        "xml_sha256": hashlib.sha256(xml_path.read_bytes()).hexdigest(),
    }
    with el._database(eurlex_dir) as db:
        db.execute(
            "INSERT INTO acts VALUES (?,?,2024,?,'2024-08-01','complete',?,NULL)",
            (celex, code, record["target_celex"], json.dumps(record)),
        )
        db.commit()

    return xml_path


def test_eurlex_hf_staging_and_checksum_validation(snapshot, archive, tmp_path):
    import pyarrow.parquet as pq

    eurlex_dir = tmp_path / "eurlex"
    xml_path = add_eurlex_act(eurlex_dir, "R")
    stage = tmp_path / "stage-all"
    configs = hf_publish.stage_hf(
        stage, snapshot=snapshot, gazzetta_archive=archive, eurlex_archive=eurlex_dir,
    )
    assert set(configs) == {"normattiva", "gazzetta", "eurlex"}
    card = (stage / "README.md").read_text(encoding="utf-8")
    assert "config_name: eurlex" in card
    assert "(Regulations `R`)" in card
    assert "path: eurlex/documents.parquet" in card
    docs = pq.read_table(stage / "eurlex" / "documents.parquet").to_pylist()
    assert len(docs) == 1
    assert docs[0]["urn"] == "urn:eurlex:celex:32024R1689"
    assert docs[0]["fonte"] == "EUR-Lex"
    assert docs[0]["fonte_versione"] == "vigente"
    assert docs[0]["covered_by_normattiva"] is False
    assert docs[0]["collections"] == ["R"]

    # Corrupt XML is rejected fail-closed.
    xml_path.write_text("corrupt", encoding="utf-8")
    with pytest.raises(ValueError, match="checksum mismatch"):
        hf_publish.stage_hf(tmp_path / "stage-corrupt", eurlex_archive=eurlex_dir)


def test_normattiva_identity_index_uses_sqlite_fast_path(tmp_path):
    from italia_corpus.gazzetta_archive import _load_normattiva_skip_set

    snapshot = tmp_path / "snap"
    snapshot.mkdir()
    with sqlite3.connect(snapshot / "corpus.sqlite") as db:
        db.execute(
            "CREATE TABLE documents "
            "(urn TEXT, codice_redazionale TEXT, data_pubblicazione TEXT, fonte TEXT)"
        )
        db.executemany(
            "INSERT INTO documents VALUES (?,?,?,?)",
            [
                ("urn:nir:stato:legge:2026-01-01;1", "26G00001", "2026-01-02", "Normattiva"),
                ("urn:gu:sg:2026-01-01;2", "26A00002", "2026-01-02", "Gazzetta Ufficiale"),
            ],
        )
        db.commit()
    index = hf_publish.normattiva_identity_index(snapshot)
    assert index == {("26G00001", "2026-01-02"): {"urn:nir:stato:legge:2026-01-01;1"}}
    reference = tmp_path / "reference"
    hf_publish.export_normattiva_identities(snapshot, reference)
    assert hf_publish.normattiva_identity_index(reference) == index
    assert hf_publish.normattiva_identity_index(reference / hf_publish.IDENTITY_FILE) == index
    assert _load_normattiva_skip_set(reference / hf_publish.IDENTITY_FILE, tmp_path) == set(index)
    (reference / hf_publish.IDENTITY_FILE).write_text('[["code", "2026-01-02", null]]')
    with pytest.raises(ValueError, match="Invalid Normattiva identity"):
        hf_publish.normattiva_identity_index(reference)


@pytest.mark.parametrize("codes", [["R", "L"], ["R", "L", "D"], ["R", "L", "D", "T"]])
def test_eurlex_coverage_survives_later_publication(tmp_path, snapshot, hub, codes):
    archive = tmp_path / "archive"
    for code in codes:
        add_eurlex_act(archive, code)
    stage = tmp_path / "stage"
    hf_publish.stage_hf(stage, eurlex_archive=archive)
    manifest = stage / "eurlex/dataset.json"
    assert json.loads(manifest.read_text())["provenance"]["doc_types"] == codes
    card = (stage / "README.md").read_text()
    assert "Regulations `R`, Directives `L`" in card
    assert ("Decisions `D`" in card) == ("D" in codes)
    assert ("Treaties `T`" in card) == ("T" in codes)
    hf_publish._verify_stage(stage)

    api = hub[0].return_value
    api.dataset_info.return_value = SimpleNamespace(
        sha="a" * 40,
        siblings=[SimpleNamespace(rfilename=f"eurlex/{name}") for name in
                  ("dataset.json", "documents.parquet", "chunks.parquet")],
    )
    api.hf_hub_download.return_value = str(manifest)
    hf_publish.publish_hf(tmp_path / "next", snapshot=snapshot, repo_id="owner/repo", token="t")
    api.hf_hub_download.assert_called_once_with(
        "owner/repo", "eurlex/dataset.json", repo_type="dataset", revision="a" * 40,
    )
    operations = api.create_commit.call_args.kwargs["operations"]
    ops = {op.path_in_repo: op.path_or_fileobj for op in operations}
    assert not any(name.startswith("eurlex/") for name in ops)
    assert b"config_name: normattiva" in ops["README.md"]
    coverage = next(line for line in card.splitlines() if line.startswith("- `eurlex`"))
    assert coverage in ops["README.md"].decode()


def test_reuse_legacy_eurlex_corrects_upload_without_changing_stage(tmp_path, hub):
    archive = tmp_path / "archive"
    add_eurlex_act(archive, "R")
    stage = tmp_path / "stage"
    configs = hf_publish.stage_hf(stage, eurlex_archive=archive)
    metadata = configs["eurlex"]
    metadata["provenance"]["doc_types"] = ["R", "L", "D", "T"]
    manifest = stage / "eurlex/dataset.json"
    manifest.write_text(json.dumps(metadata))
    card = stage / "README.md"
    legacy = card.read_text().replace(
        "(Regulations `R`)", "(Regulations `R`, Directives `L`, Decisions `D`, Treaties `T`)",
    )
    card.write_text(legacy)
    api = hub[0].return_value
    api.dataset_info.return_value = SimpleNamespace(sha="b" * 40, siblings=[])
    hf_publish.publish_hf(stage, reuse_stage=True, repo_id="owner/repo", token="t")
    operations = api.create_commit.call_args.kwargs["operations"]
    ops = {op.path_in_repo: op.path_or_fileobj for op in operations}
    assert b"(Regulations `R`)" in ops["README.md"]
    assert json.loads(ops["eurlex/dataset.json"])["provenance"]["doc_types"] == ["R"]
    assert card.read_text() == legacy
    assert json.loads(manifest.read_text()) == metadata

    metadata["provenance"]["doc_types"] = ["R", "L"]
    manifest.write_text(json.dumps(metadata))
    with pytest.raises(hf_publish.InvalidHfStage, match="document types"):
        hf_publish._verify_stage(stage)


def test_stage_normattiva_from_artifacts_reuses_parquet_without_reading_markdown(
    tmp_path, monkeypatch,
):
    import pyarrow.parquet as pq
    from italia_corpus import snapshot as snapshots

    clean_snap = tmp_path / "clean-snap"
    (clean_snap / "atti").mkdir(parents=True)
    (clean_snap / "collections").mkdir()
    (clean_snap / "atti" / "001G0001.md").write_text(
        "---\n"
        "urn: urn:nir:stato:legge:2001-01-01;1\n"
        "codice_redazionale: 001G0001\n"
        "tipo: LEGGE\n"
        "numero: '1'\n"
        "data: 2001-01-01\n"
        "entrata_in_vigore: 2001-01-02\n"
        "titolo: Legge di prova\n"
        "fonte: Normattiva\n"
        "vigente: true\n"
        "---\n\n"
        '<a id="art-1" data-akn-name="article"></a>\n'
        "## Art. 1\n\nTesto della legge di prova.\n",
        encoding="utf-8",
    )
    (clean_snap / "collections" / "leggi.json").write_text(
        json.dumps({"name": "Leggi", "urns": ["urn:nir:stato:legge:2001-01-01;1"]}),
        encoding="utf-8",
    )
    (clean_snap / "manifest.json").write_text(
        json.dumps({"coverage_date": "2026-12-25", "counts": {"acts": 1}}),
        encoding="utf-8",
    )
    (clean_snap / "urn-index.json").write_text(
        json.dumps({"documents": {"urn:nir:stato:legge:2001-01-01;1": {"path": "atti/001G0001.md"}}}),
        encoding="utf-8",
    )
    (clean_snap / "delta.json").write_text(json.dumps({"added": [], "modified": [], "removed": []}), encoding="utf-8")
    (clean_snap / "SOURCE_CONDITIONS.md").write_text("Normattiva\n", encoding="utf-8")

    artifacts = tmp_path / "artifacts"
    snapshots.build_artifacts(clean_snap, artifacts)

    direct_stage = tmp_path / "stage-direct"
    direct_configs = hf_publish.stage_hf(direct_stage, snapshot=clean_snap)

    # Forbid reading atti/*.md while staging from artifacts.
    real_open = Path.open

    def guarded_open(path, *args, **kwargs):
        if path.suffix == ".md" and path.is_relative_to(clean_snap / "atti"):
            pytest.fail(f"Unexpected Markdown read when staging from artifacts: {path}")
        return real_open(path, *args, **kwargs)

    monkeypatch.setattr(Path, "open", guarded_open)
    reused_stage = tmp_path / "stage-artifacts"
    assert cli.main([
        "publish-hf", str(reused_stage),
        "--normattiva", str(clean_snap),
        "--normattiva-artifacts", str(artifacts),
        "--dry-run",
    ]) == 0

    reused_meta = json.loads((reused_stage / "normattiva" / "dataset.json").read_text())
    assert reused_meta["passages_with_known_start"] == 1
    chunk = pq.read_table(reused_stage / "normattiva" / "chunks.parquet").to_pylist()[0]
    assert chunk["valid_from"] == "2001-01-02" and chunk["temporal_known"] is True
    assert reused_meta["documents"] == direct_configs["normattiva"]["documents"]
    assert reused_meta["chunks"] == direct_configs["normattiva"]["chunks"]
    assert reused_meta["max_chars"] == direct_configs["normattiva"]["max_chars"]
    assert (
        pq.read_table(reused_stage / "normattiva" / "documents.parquet").to_pylist()
        == pq.read_table(direct_stage / "normattiva" / "documents.parquet").to_pylist()
    )
    assert (
        pq.read_table(reused_stage / "normattiva" / "chunks.parquet").to_pylist()
        == pq.read_table(direct_stage / "normattiva" / "chunks.parquet").to_pylist()
    )

"""Stage and publish the Normattiva snapshot and Gazzetta text archive."""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import time
from collections.abc import Iterator
from contextlib import closing
from importlib.resources import files
from itertools import groupby
from pathlib import Path
from tempfile import TemporaryDirectory

from .akn import akn_xml_to_markdown
from .config import WORKER_PROCESSES, logger
from .dataset import (
    CHUNK_FIELDS, DOCUMENT_FIELDS, chunk_records, document_record, document_records,
    load_json, parquet_schema, write_json,
)
from .frontmatter import MissingFrontmatterError, ParseError, read_frontmatter

CONFIGS = ("normattiva", "gazzetta", "eurlex")
SPLITS = ("documents", "chunks")
GAZZETTA_SERIES = ("sg", "s1", "s2", "s3")  # The two Serie Generale catalogs share sg.
EURLEX_TYPES = ("R", "L", "D")
SOURCE_CONDITIONS = "SOURCE_CONDITIONS.md"
BATCH_TEXT_BYTES = 64 * 1024 * 1024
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


def normattiva_identity_index(snapshot: Path) -> dict[tuple[str, str], set[str]]:
    """Index Normattiva acts by (codice_redazionale, data_pubblicazione) -> set of urn:nir."""
    if not (snapshot / "atti").is_dir():
        raise ValueError("Normattiva reference snapshot must contain atti/")
    identities: dict[tuple[str, str], set[str]] = {}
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


def gazzetta_records(
    archive: Path,
    *,
    normattiva_identities: dict[tuple[str, str], set[str]] | None = None,
    reconciliation_stats: dict[str, int] | None = None,
) -> Iterator[dict]:
    archive = archive.resolve()
    database = (archive / "archive.sqlite").as_uri() + "?mode=ro"
    reconcile_enabled = bool(normattiva_identities)
    with closing(sqlite3.connect(database, uri=True)) as db:
        columns = {row[1] for row in db.execute("PRAGMA table_info(acts)")}
        if {"series", "articles", "urn"} <= columns and db.execute("""
            SELECT 1 FROM acts WHERE status='complete'
              AND (series IS NULL OR series='' OR articles IS NULL OR urn IS NULL OR urn='')
            LIMIT 1
        """).fetchone() is None:
            query = """
                SELECT record FROM acts
                WHERE status='complete' AND series IN (?, ?, ?, ?) AND articles > 0
                ORDER BY urn, url
            """
        else:
            query = """
                SELECT record FROM acts
                WHERE status='complete'
                  AND json_extract(record, '$.series') IN (?, ?, ?, ?)
                  AND json_extract(record, '$.articles') > 0
                ORDER BY json_extract(record, '$.urn'), url
            """
        rows = db.execute(query, GAZZETTA_SERIES)
        for urn, sources in groupby((json.loads(row[0]) for row in rows), lambda act: act["urn"]):
            # The same act can be reached from both Serie Generale catalogs. Its XML
            # may have been refreshed through one URL since the other was recorded.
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
                metadata, markdown, stats = akn_xml_to_markdown(
                    content.decode("utf-8"), {}, source["path"], "O"
                )
                if metadata.urn != urn or metadata.fonte != "Gazzetta Ufficiale" or not stats.articles:
                    raise ValueError(f"Gazzetta XML identity or text mismatch for {urn}")
                canonical_urn: str | None = None
                covered: bool | None = None
                if reconcile_enabled and normattiva_identities is not None:
                    matches = normattiva_identities.get(
                        (source.get("code", ""), source.get("publication_date", "")), set(),
                    )
                    if len(matches) == 1:
                        canonical_urn = next(iter(matches))
                        covered = True
                        if reconciliation_stats is not None:
                            reconciliation_stats["covered_by_normattiva"] += 1
                    elif len(matches) > 1:
                        covered = True
                        if reconciliation_stats is not None:
                            reconciliation_stats["covered_by_normattiva"] += 1
                            reconciliation_stats["ambiguous_matches"] += 1
                    else:
                        covered = False
                        if reconciliation_stats is not None:
                            reconciliation_stats["gazzetta_only"] += 1
                yield document_record(
                    source["path"], markdown, collections=[source["series"]],
                    canonical_urn=canonical_urn,
                    covered_by_normattiva=covered,
                    text_complete=source.get("text_complete"),
                )
                break
            else:
                raise ValueError(f"No Gazzetta XML matches the archived checksum for {urn}")


def eurlex_records(archive: Path) -> Iterator[dict]:
    archive = archive.resolve()
    database = (archive / "archive.sqlite").as_uri() + "?mode=ro"
    with closing(sqlite3.connect(database, uri=True)) as db:
        rows = db.execute(
            """
            SELECT record FROM acts
            WHERE status='complete' AND doc_type IN (?, ?, ?)
            ORDER BY celex
            """,
            EURLEX_TYPES,
        )
        for (raw_record,) in rows:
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
            metadata, markdown, stats = akn_xml_to_markdown(
                content.decode("utf-8"), {}, source["path"], source_format
            )
            if metadata.urn != urn or metadata.fonte != "EUR-Lex" or not stats.articles:
                raise ValueError(f"EUR-Lex XML identity or text mismatch for {urn}")
            yield document_record(
                source["path"], markdown, collections=[source["doc_type"]],
                covered_by_normattiva=False,
                text_complete=True,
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


def _write_config(
    destination: Path, documents: Iterator[dict], provenance: dict, max_chars: int
) -> dict:
    import pyarrow as pa
    import pyarrow.parquet as pq

    pa.set_cpu_count(WORKER_PROCESSES)
    destination.mkdir()
    # Datasets loads all splits in a config with one Arrow schema. Passage-only
    # fields are null in the documents split.
    schema = parquet_schema(DOCUMENT_FIELDS + CHUNK_FIELDS)
    doc_path = destination / "documents.parquet"
    chunk_path = destination / "chunks.parquet"
    doc_batch: list[dict] = []
    chunk_batch: list[dict] = []
    doc_bytes = chunk_bytes = 0
    doc_count = chunk_count = known_start = 0
    writer_options = {"compression": "zstd", "compression_level": 3}
    with (
        pq.ParquetWriter(doc_path, schema, **writer_options) as doc_writer,
        pq.ParquetWriter(chunk_path, schema, **writer_options) as chunk_writer,
    ):
        for document in documents:
            doc_count += 1
            document_bytes = len(document["text"].encode("utf-8"))
            if doc_batch and (
                len(doc_batch) == 512 or doc_bytes + document_bytes > BATCH_TEXT_BYTES
            ):
                doc_writer.write_table(pa.Table.from_pylist(doc_batch, schema=schema))
                doc_batch.clear()
                doc_bytes = 0
            doc_batch.append(document)
            doc_bytes += document_bytes
            for chunk in chunk_records(document, max_chars):
                chunk_count += 1
                known_start += int(chunk["temporal_known"])
                passage_bytes = len(chunk["text"].encode("utf-8"))
                if chunk_batch and (
                    len(chunk_batch) == 4096 or chunk_bytes + passage_bytes > BATCH_TEXT_BYTES
                ):
                    chunk_writer.write_table(pa.Table.from_pylist(chunk_batch, schema=schema))
                    chunk_batch.clear()
                    chunk_bytes = 0
                chunk_batch.append(chunk)
                chunk_bytes += passage_bytes
        if doc_batch:
            doc_writer.write_table(pa.Table.from_pylist(doc_batch, schema=schema))
        if chunk_batch:
            chunk_writer.write_table(pa.Table.from_pylist(chunk_batch, schema=schema))

    result = {
        "schema_version": 1, "documents": doc_count, "chunks": chunk_count,
        "max_chars": max_chars, "passages_with_known_start": known_start,
        "passages_with_unknown_start": chunk_count - known_start,
        "source_conditions": f"../{SOURCE_CONDITIONS}", "provenance": provenance,
    }
    _verify_parquet(destination, result)
    write_json(destination / "dataset.json", result)
    return result


def _card(configs: set[str]) -> str:
    lines = ["---", "language:", "- it", "license: other",
             "license_name: Normattiva and Gazzetta Ufficiale source conditions",
             f"license_link: {SOURCE_CONDITIONS}", "configs:"]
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
            "and the four text catalogs for Serie Generale, Corte costituzionale, Unione europea "
            "and Regioni. The [manifest summary](gazzetta/dataset.json) describes the export. "
            "Rows reflect acts available in the archive and can have incomplete text. "
            "When reconciled against a Normattiva snapshot, `covered_by_normattiva` flags overlap "
            "and `canonical_urn` links unique `(codice_redazionale, data_pubblicazione)` matches "
            "to their `urn:nir:` act. The archive and snapshot can be updated independently.",
        ]
    if "eurlex" in configs:
        lines += [
            "- `eurlex` contains in-force EU secondary legislation (Regulations `R`, Directives "
            "`L`, Decisions `D`) in Italian from EUR-Lex CELLAR, preferring the latest "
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


def stage_hf(
    destination: Path,
    *,
    snapshot: Path | None = None,
    gazzetta_archive: Path | None = None,
    eurlex_archive: Path | None = None,
    normattiva_reference: Path | None = None,
    max_chars: int = 1200,
) -> dict:
    if snapshot is None and gazzetta_archive is None and eurlex_archive is None:
        raise ValueError("Provide --normattiva, --gazzetta, or --eurlex")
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
        if snapshot is not None:
            if not (snapshot / "atti").is_dir():
                raise ValueError("snapshot must contain atti/")
            manifest_path = snapshot / "manifest.json"
            manifest = load_json(manifest_path, {})

            def tracked_normattiva() -> Iterator[dict]:
                for document in document_records(snapshot, include_originals=False):
                    if (
                        gazzetta_archive is not None
                        and document.get("fonte") == "Normattiva"
                        and (urn := document.get("urn")) and urn.startswith("urn:nir:")
                        and (code := document.get("codice_redazionale"))
                        and (pub_date := document.get("data_pubblicazione"))
                    ):
                        normattiva_identities.setdefault((code, pub_date), set()).add(urn)
                    yield document

            configs["normattiva"] = _write_config(
                stage / "normattiva", tracked_normattiva(),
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
            configs["gazzetta"] = _write_config(
                stage / "gazzetta",
                gazzetta_records(
                    gazzetta_archive,
                    normattiva_identities=normattiva_identities if reconciled else None,
                    reconciliation_stats=reconciliation_stats if reconciled else None,
                ),
                provenance,
                max_chars,
            )
            if reconciled:
                provenance.update(reconciliation_stats)
                write_json(stage / "gazzetta" / "dataset.json", configs["gazzetta"])
        if eurlex_archive is not None:
            configs["eurlex"] = _write_config(
                stage / "eurlex", eurlex_records(eurlex_archive),
                {"source": "EUR-Lex CELLAR Italian secondary legislation",
                 "doc_types": list(EURLEX_TYPES)},
                max_chars,
            )
        conditions = files("italia_corpus").joinpath(SOURCE_CONDITIONS)
        (stage / SOURCE_CONDITIONS).write_bytes(conditions.read_bytes())
        (stage / "README.md").write_text(_card(set(configs)), encoding="utf-8")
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
        if not configs or card != _card(set(configs)):
            raise ValueError("Missing or invalid staged dataset card")
        conditions = files("italia_corpus").joinpath(SOURCE_CONDITIONS)
        if (destination / SOURCE_CONDITIONS).read_bytes() != conditions.read_bytes():
            raise ValueError("Invalid staged source conditions")
        return configs
    except (OSError, ValueError) as exc:
        raise InvalidHfStage(f"Invalid Hugging Face stage: {exc}") from None


def _upload(destination: Path, configs: set[str], repo_id: str, token: str) -> str:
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
            paths = [SOURCE_CONDITIONS]
            for config in CONFIGS:
                if config in configs:
                    paths.extend(_config_files(config))
            operations = [
                CommitOperationAdd(path_in_repo=name, path_or_fileobj=destination / name)
                for name in paths
            ]
            operations.append(CommitOperationAdd(
                path_in_repo="README.md", path_or_fileobj=_card(configs | published).encode("utf-8")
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
    gazzetta_archive: Path | None = None,
    eurlex_archive: Path | None = None,
    normattiva_reference: Path | None = None,
    max_chars: int = 1200,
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
            or gazzetta_archive is not None
            or eurlex_archive is not None
            or normattiva_reference is not None
        ):
            raise ValueError(
                "--reuse-stage does not take --normattiva, --gazzetta, "
                "--eurlex, or --normattiva-reference"
            )
        configs = _verify_stage(destination)
    else:
        configs = stage_hf(
            destination,
            snapshot=snapshot,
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
            result["commit_url"] = _upload(destination, set(configs), repo_id, token)
        finally:
            logger.info("Hugging Face upload attempt took %.1fs (%d staged bytes)",
                        time.monotonic() - started, stage_bytes)
    return result

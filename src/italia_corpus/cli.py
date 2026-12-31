"""Local corpus CLI backed by the published SQLite artifact."""

from __future__ import annotations

import argparse
import json
import os
import shutil
import sqlite3
import sys
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

DEFAULT_REPO = "casungo/italia-corpus"
# Keep the public JSON shape stable across release database versions.
_DOCUMENT_FIELDS = (
    "d.urn, d.codice_redazionale, d.tipo, d.data, d.titolo, d.stato_atto, "
    "d.valid_from, d.valid_to, d.path, d.text"
)
REQUIRED_ASSETS = ("corpus.sqlite", "manifest.json", "urn-index.json")


def _print(value, as_json: bool) -> None:
    print(json.dumps(value, ensure_ascii=False, indent=2) if as_json else value)


def _connect(path: Path) -> sqlite3.Connection:
    if not path.is_file():
        raise FileNotFoundError(f"database not found: {path}; run `italia-corpus download`")
    connection = sqlite3.connect(path)
    connection.row_factory = sqlite3.Row
    return connection


def _get(args: argparse.Namespace) -> int:
    if args.vigente_al:
        if not args.article:
            raise ValueError("--vigente-al richiede --article: il testo completo può contenere versioni diverse")
        from .akn import _iso_date
        if _iso_date(args.vigente_al) != args.vigente_al:
            raise ValueError("vigente-al must be YYYY-MM-DD")
    with _connect(args.database) as db:
        if args.article:
            sql = "SELECT * FROM articles WHERE document_urn = ? AND anchor = ?"
            values: list[str] = [args.urn, args.article]
            if args.vigente_al:
                sql += " AND valid_from <= ? AND (valid_to IS NULL OR valid_to > ?)"
                values.extend([args.vigente_al, args.vigente_al])
            sql += " ORDER BY COALESCE(valid_from, '') DESC, version DESC LIMIT 1"
            row = db.execute(sql, values).fetchone()
        else:
            fields = _DOCUMENT_FIELDS if db.execute("PRAGMA user_version").fetchone()[0] == 1 else "d.*"
            row = db.execute(
                f"SELECT {fields} FROM documents d WHERE d.urn = ?", (args.urn,)
            ).fetchone()
    if not row:
        return 1
    value = dict(row)
    _print(value if args.json else value["text"], args.json)
    return 0


def _search(args: argparse.Namespace) -> int:
    if args.vigente_al:
        from .akn import _iso_date
        if _iso_date(args.vigente_al) != args.vigente_al:
            raise ValueError("vigente-al must be YYYY-MM-DD")
    with _connect(args.database) as db:
        # Only external-content release indexes guarantee matching rowids.
        shared_rowids = db.execute("PRAGMA user_version").fetchone()[0] == 1
        fields = (_DOCUMENT_FIELDS if shared_rowids else "d.*") if args.json else "d.urn, d.titolo"
        values: tuple[str | int, ...]
        if args.vigente_al:
            if shared_rowids and not db.execute(
                "SELECT 1 FROM articles WHERE valid_from<=? LIMIT 1", (args.vigente_al,)
            ).fetchone():
                # Even snapshots without dated articles must reject invalid FTS syntax.
                db.execute("SELECT rowid FROM articles_fts WHERE articles_fts MATCH ? LIMIT 1",
                           (args.query,))
                return 1
            join = "a.rowid=f.rowid" if shared_rowids else (
                "a.document_urn=f.document_urn AND a.anchor=f.anchor AND a.version=f.version"
            )
            sql = f"""
                SELECT {fields} FROM documents d WHERE d.urn IN (
                    SELECT a.document_urn FROM articles_fts f JOIN articles a ON {join}
                    WHERE articles_fts MATCH ?
                        AND a.valid_from<=? AND (a.valid_to IS NULL OR a.valid_to>?)
                ) ORDER BY d.urn LIMIT ?
            """
            values = (args.query, args.vigente_al, args.vigente_al, args.limit)
        else:
            join = "d.rowid=f.rowid" if shared_rowids else "d.urn=f.urn"
            sql = f"""
                SELECT {fields} FROM documents_fts f JOIN documents d ON {join}
                WHERE documents_fts MATCH ? ORDER BY rank LIMIT ?
            """
            values = (args.query, args.limit)
        rows = [dict(row) for row in db.execute(sql, values)]
    if not rows:
        return 1
    _print(rows if args.json else "\n\n".join(f"{r['urn']}\n{r['titolo']}" for r in rows), args.json)
    return 0


def _verify(args: argparse.Namespace) -> int:
    from .snapshot import SCHEMA_VERSION, sha256_file

    root = args.directory
    sums = root / "SHA256SUMS"
    failures = []
    if not sums.is_file():
        failures.append("SHA256SUMS missing")
    else:
        checksums = set()
        entries: list[tuple[str, str, Path] | str] = []
        to_hash: list[Path] = []
        for line in sums.read_text(encoding="ascii").splitlines():
            try:
                digest, name = line.split("  ", 1)
                path = root / name
                if Path(name).name != name or len(digest) != 64:
                    raise ValueError
                checksums.add(name)
                entries.append((name, digest, path))
                if (name in REQUIRED_ASSETS or path.exists()) and path.is_file():
                    to_hash.append(path)
            except ValueError:
                entries.append(f"malformed checksum line: {line}")
        if len(to_hash) > 1:
            with ThreadPoolExecutor(max_workers=min(4, len(to_hash))) as pool:
                digests = dict(zip(to_hash, pool.map(sha256_file, to_hash), strict=True))
        else:
            digests = {path: sha256_file(path) for path in to_hash}
        for entry in entries:
            if isinstance(entry, str):
                failures.append(entry)
                continue
            name, digest, path = entry
            if (name in REQUIRED_ASSETS or path.exists()) and (
                not path.is_file() or digests.get(path) != digest
            ):
                failures.append(f"checksum: {name}")
        for name in REQUIRED_ASSETS:
            if name not in checksums:
                failures.append(f"checksum missing: {name}")
    manifest = root / "manifest.json"
    index_path = root / "urn-index.json"
    database = root / "corpus.sqlite"
    if not manifest.is_file():
        failures.append("manifest schema")
    else:
        manifest_data = json.loads(manifest.read_text(encoding="utf-8"))
        if manifest_data.get("schema_version") != SCHEMA_VERSION:
            failures.append("manifest schema")
    if not index_path.is_file():
        failures.append("urn-index.json missing")
    else:
        index = json.loads(index_path.read_text(encoding="utf-8"))
        documents = index.get("documents", {})
        codes = index.get("by_codice_redazionale", {})
        if index.get("schema_version") != SCHEMA_VERSION:
            failures.append("urn index schema")
        for urn, document in documents.items():
            code = document.get("codice_redazionale")
            reference = {"path": document.get("path"), "urn": urn}
            if not code or reference not in codes.get(code, []):
                failures.append(f"index reference: {urn}")
    if not database.is_file():
        failures.append("corpus.sqlite missing")
    elif manifest.is_file() and index_path.is_file():
        with sqlite3.connect(database) as db:
            integrity = db.execute("PRAGMA integrity_check").fetchone()[0]
            foreign_keys = db.execute("PRAGMA foreign_key_check").fetchall()
            count = db.execute("SELECT count(*) FROM documents").fetchone()[0]
            article_count = db.execute("SELECT count(*) FROM articles").fetchone()[0]
            urns = {row[0] for row in db.execute("SELECT urn FROM documents")}
        if integrity != "ok":
            failures.append(f"SQLite integrity: {integrity}")
        if foreign_keys:
            failures.append("SQLite foreign keys")
        if count != manifest_data.get("counts", {}).get("acts") or urns != set(documents):
            failures.append("SQLite document count/references")
        if article_count != manifest_data.get("counts", {}).get("articles"):
            failures.append("SQLite article count")
    _print({"ok": not failures, "failures": failures}, True)
    return 1 if failures else 0


def _download(args: argparse.Namespace) -> int:
    api = f"https://api.github.com/repos/{args.repo}/releases/{'latest' if args.version == 'latest' else 'tags/snapshot-' + args.version}"
    request = urllib.request.Request(api, headers={"Accept": "application/vnd.github+json", "User-Agent": "italia-corpus/3"})
    with urllib.request.urlopen(request) as response:
        release = json.load(response)
    args.directory.mkdir(parents=True, exist_ok=True)
    wanted = set(args.assets)
    found = 0
    available = {asset["name"]: asset["browser_download_url"] for asset in release["assets"]}
    for name in wanted:
        if url := available.get(name):
            urllib.request.urlretrieve(url, args.directory / name)
            found += 1
            continue
        parts = [item for item in sorted(available) if item.startswith(f"{name}.part")]
        if not parts:
            continue
        temporary = args.directory / f"{name}.partial"
        with temporary.open("wb") as destination:
            for part in parts:
                with urllib.request.urlopen(available[part]) as source:
                    shutil.copyfileobj(source, destination)
        temporary.replace(args.directory / name)
        found += 1
    return 0 if found == len(wanted) else 1


class _ExplicitSinceYear(argparse.Action):
    def __call__(self, parser, namespace, values, option_string=None):
        setattr(namespace, self.dest, values)
        setattr(namespace, "since_year_explicit", True)


def _parse_source_since_years(entries: list[str] | None) -> dict[str, int] | None:
    if not entries:
        return None
    mapping: dict[str, int] = {}
    for raw in entries:
        item = raw.strip()
        if "=" not in item:
            raise ValueError(f"--source-since-year must be SOURCE=YEAR (year >= 1861), got {raw!r}")
        source_id, year_str = item.split("=", 1)
        source_id = source_id.strip()
        year_str = year_str.strip()
        if (
            not source_id
            or any(ch.isspace() for ch in source_id)
            or not (year_str.isascii() and year_str.isdigit())
            or int(year_str) < 1861
        ):
            raise ValueError(f"--source-since-year must be SOURCE=YEAR (year >= 1861), got {raw!r}")
        mapping[source_id] = int(year_str)
    return mapping


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="italia-corpus")
    parser.add_argument("--json", action="store_true", help="machine-readable output")
    sub = parser.add_subparsers(dest="command", required=True)
    get = sub.add_parser("get")
    get.add_argument("--urn", required=True)
    get.add_argument("--article", help="stable article anchor, for example art-575")
    get.add_argument("--vigente-al", help="return the article only if valid on YYYY-MM-DD")
    get.add_argument("--database", type=Path, default=Path("corpus.sqlite"))
    get.set_defaults(handler=_get)
    search = sub.add_parser("search")
    search.add_argument("query")
    search.add_argument("--vigente-al")
    search.add_argument("--limit", type=int, default=20)
    search.add_argument("--database", type=Path, default=Path("corpus.sqlite"))
    search.set_defaults(handler=_search)
    verify = sub.add_parser("verify")
    verify.add_argument("directory", nargs="?", type=Path, default=Path("."))
    verify.set_defaults(handler=_verify)
    download = sub.add_parser("download")
    download.add_argument("--version", default="latest")
    download.add_argument("--repo", default=DEFAULT_REPO)
    download.add_argument("--directory", type=Path, default=Path("."))
    download.add_argument("--assets", nargs="+", default=[*REQUIRED_ASSETS, "SHA256SUMS"])
    download.set_defaults(handler=_download)
    from .dataset import DEFAULT_CHUNK_MAX_CHARS

    prepare = sub.add_parser("prepare", help="export typed datasets and an incremental passage index")
    prepare.add_argument("snapshot", type=Path)
    prepare.add_argument("destination", type=Path)
    prepare.add_argument("--max-chars", type=int, default=DEFAULT_CHUNK_MAX_CHARS)
    prepare.add_argument("--index-only", action="store_true", help="build only the passage index")
    prepare.set_defaults(handler=_prepare)

    publish = sub.add_parser("publish-hf", help="stage or publish Parquet datasets on Hugging Face")
    publish.add_argument("destination", type=Path, help="staging directory (empty for a new export)")
    publish.add_argument(
        "--normattiva", dest="snapshot", type=Path,
        help="validated Normattiva Git snapshot",
    )
    publish.add_argument(
        "--normattiva-artifacts", dest="normattiva_artifacts", type=Path,
        help="reuse corpus.parquet/chunks.parquet already built by build_artifacts",
    )
    publish.add_argument(
        "--gazzetta", dest="gazzetta_archive", type=Path,
        help="Gazzetta Ufficiale text archive directory",
    )
    publish.add_argument(
        "--eurlex", dest="eurlex_archive", type=Path,
        help="EUR-Lex Italian archive directory",
    )
    publish.add_argument(
        "--parlamento", dest="parlamento_archive", type=Path,
        help="Parlamento italiano archive directory",
    )
    publish.add_argument(
        "--giurisprudenza", dest="giurisprudenza_archive", type=Path,
        help="Giurisprudenza aperta archive directory",
    )
    publish.add_argument(
        "--regioni", dest="regioni_archive", type=Path,
        help="Legislazione regionale e Province autonome archive directory",
    )
    publish.add_argument(
        "--prassi", dest="prassi_archive", type=Path,
        help="Prassi amministrativa e Autorità indipendenti archive directory",
    )
    publish.add_argument(
        "--lavoro-locali", dest="lavoro_locali_archive", type=Path,
        help="Contrattazione collettiva (CNEL/ARAN) e fonti locali (DAIT) archive directory",
    )
    publish.add_argument(
        "--include-openga",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="include OpenGA (CC BY 4.0) metadata records when exporting --giurisprudenza (default: enabled)",
    )
    publish.add_argument(
        "--normattiva-reference", type=Path,
        help="Normattiva snapshot used only to reconcile Gazzetta overlap without exporting normattiva",
    )
    publish.add_argument("--max-chars", type=int, default=DEFAULT_CHUNK_MAX_CHARS)
    publish.add_argument("--repo-id", help="Hugging Face dataset owner/name (or HF_DATASET_REPO)")
    publish.add_argument("--dry-run", action="store_true", help="build and verify files locally")
    publish.add_argument(
        "--reuse-stage", action="store_true", help="verify and reuse an existing Parquet export"
    )
    publish.set_defaults(handler=_publish_hf)
    sample = sub.add_parser("benchmark-sample", help="create the reproducible bounded evaluation snapshot")
    sample.add_argument("snapshot", type=Path)
    sample.add_argument("questions", type=Path)
    sample.add_argument("destination", type=Path)
    sample.set_defaults(handler=_sample)
    gazette = sub.add_parser("gazzetta-sync", help="cache original publications; never publishes")
    gazette.add_argument("destination", type=Path)
    gazette.add_argument("--since")
    gazette.add_argument("--until")
    gazette.add_argument("--series", nargs="+", default=["sg"])
    gazette.set_defaults(handler=_gazzetta)
    from .__main__ import configure_normattiva

    configure_normattiva(sub.add_parser("normattiva", help="run the Normattiva snapshot pipeline"))
    archive = sub.add_parser(
        "gazzetta",
        help="resume Gazzetta Ufficiale fascicles and act acquisition; never publishes to Git",
    )
    archive.set_defaults(since_year_explicit=False)
    archive.add_argument("destination", type=Path)
    archive.add_argument("--since-year", type=int, default=2000, action=_ExplicitSinceYear)
    archive.add_argument("--until-year", type=int)
    archive.add_argument("--kinds", nargs="+", choices=["pdf", "text"], default=["text"])
    archive.add_argument("--sources", nargs="+", default=[])
    archive.add_argument(
        "--source-since-year",
        action="append",
        metavar="SOURCE=YEAR",
        help="override start year for one source (repeatable, e.g. testuale-regioni=1988)",
    )
    archive.add_argument("--max-downloads", type=int)
    archive.add_argument("--pdf-workers", type=int, choices=[1, 2, 4], default=2)
    archive.add_argument("--text-workers", type=int)
    archive.add_argument(
        "--normattiva-reference", type=Path,
        help="Normattiva snapshot used to skip acts already covered by Normattiva",
    )
    archive.add_argument("--verify", action="store_true", help="check archived binary hashes and requeue missing or damaged files")
    archive.add_argument("--prune-http-cache", action="store_true", help="delete stale raw HTML cache files under http/")
    archive.add_argument("--compact-db", action="store_true", help="trim redundant resource lists and VACUUM archive.sqlite")
    archive.add_argument(
        "--drain-pending",
        action="store_true",
        help="drain orphan/pending rows in acts without modifying window discovery",
    )
    archive.add_argument("--loop", action="store_true", help="continuously backfill and re-check on schedule")
    archive.add_argument("--ipv4-only", action="store_true", help="disable IPv6 in this process for urllib3 connections")
    archive.set_defaults(handler=_gazzetta_archive)
    backfill_s3 = sub.add_parser(
        "gazzetta-backfill-s3",
        help="backfill is_normative and normalized regional metadata on s3 acts in archive.sqlite",
    )
    backfill_s3.add_argument("destination", type=Path)
    mode_group = backfill_s3.add_mutually_exclusive_group()
    mode_group.add_argument(
        "--dry-run",
        action="store_true",
        default=True,
        help="inspect archive.sqlite in read-only mode and report coverage stats (default)",
    )
    mode_group.add_argument(
        "--apply",
        action="store_true",
        help="persist normalized s3 metadata and is_normative updates into archive.sqlite",
    )
    backfill_s3.set_defaults(handler=_gazzetta_backfill_s3)
    eurlex = sub.add_parser(
        "eurlex",
        help="resume EU legislation, corrigenda, preparatory acts and CJEU case-law in Italian from EUR-Lex CELLAR",
    )
    eurlex.add_argument("destination", type=Path)
    eurlex.add_argument("--since-year", type=int, default=1952)
    eurlex.add_argument("--until-year", type=int)
    eurlex.add_argument(
        "--types",
        nargs="+",
        choices=["R", "L", "D", "T", "COR", "PC", "DC", "SC", "CJ", "CO", "CC"],
        default=["R", "L"],
    )
    eurlex.add_argument(
        "--include-repealed",
        action="store_true",
        help="include non-in-force / repealed sector 3 acts (R, L, D)",
    )
    eurlex.add_argument(
        "--include-corrigenda",
        action="store_true",
        help="also acquire sector 3 corrigenda (COR / R( CELEX)",
    )
    eurlex.add_argument("--workers", type=int, default=10)
    eurlex.add_argument("--max-downloads", type=int)
    eurlex.add_argument("--verify", action="store_true", help="check archived XML hashes and requeue damaged acts")
    eurlex.add_argument("--loop", action="store_true", help="continuously backfill and re-check on schedule")
    eurlex.set_defaults(handler=_eurlex_archive)
    parlamento = sub.add_parser(
        "parlamento",
        help="resume Italian parliamentary works (Camera ELI-DL, Senato SPARQL & AKN XML)",
    )
    parlamento.add_argument("destination", type=Path)
    parlamento.add_argument("--legislatures", nargs="+", type=int, default=[19])
    parlamento.add_argument(
        "--sources",
        nargs="+",
        choices=["camera-elidl", "senato-sparql", "senato-akn"],
        default=["camera-elidl", "senato-sparql", "senato-akn"],
    )
    parlamento.add_argument("--max-items", type=int)
    parlamento.add_argument(
        "--resume-from-id-fase",
        help="start senato-akn acquisition from this numeric id_fase (inclusive)",
    )
    parlamento.add_argument(
        "--reset-cursor",
        action="store_true",
        help="ignore saved senato-akn id_fase cursor and scan from the beginning",
    )
    parlamento.add_argument(
        "--normattiva-reference",
        type=Path,
        help="Normattiva snapshot (read-only) used to verify approved law URN coverage",
    )
    parlamento.add_argument(
        "--verify", action="store_true", help="verify archived AKN XML checksums and requeue damaged files"
    )
    parlamento.add_argument("--loop", action="store_true", help="continuously update on schedule with optional HF publication")
    parlamento.set_defaults(handler=_parlamento_archive)
    giurisprudenza = sub.add_parser(
        "giurisprudenza",
        help="resume open case-law archives (Corte costituzionale, OpenGA metadata, CEDU HUDOC)",
    )
    giurisprudenza.add_argument("destination", type=Path)
    giurisprudenza.add_argument(
        "--sources",
        nargs="+",
        choices=["corte-costituzionale", "openga", "hudoc"],
        default=["corte-costituzionale", "openga", "hudoc"],
    )
    giurisprudenza.add_argument(
        "--corte-partitions",
        nargs="+",
        choices=["2001_oggi", "1981_2000", "1956_1980"],
        default=["2001_oggi"],
    )
    giurisprudenza.add_argument("--hudoc-language", help="optional HUDOC language ISO code (e.g. ENG, FRE, ITA)")
    giurisprudenza.add_argument("--max-items", type=int)
    giurisprudenza.add_argument(
        "--reset-cursor",
        action="store_true",
        help="reset saved HUDOC cursor and restart from offset 0",
    )
    giurisprudenza.add_argument(
        "--normattiva-reference",
        type=Path,
        help="Normattiva snapshot (read-only) used to cross-link impugned/unconstitutional URNs",
    )
    giurisprudenza.add_argument("--verify", action="store_true", help="run SQLite integrity check")
    giurisprudenza.add_argument("--loop", action="store_true", help="continuously update on schedule with optional HF publication")
    giurisprudenza.set_defaults(handler=_giurisprudenza_archive)
    from .prassi_archive import ALL_SOURCES as PRASSI_ALL_SOURCES, DEFAULT_SOURCES as PRASSI_DEFAULT_SOURCES

    prassi = sub.add_parser(
        "prassi",
        help="resume administrative guidance & independent authorities archives",
    )
    prassi.add_argument("destination", type=Path)
    prassi.add_argument(
        "--sources",
        nargs="+",
        choices=list(PRASSI_ALL_SOURCES),
        default=list(PRASSI_DEFAULT_SOURCES),
    )
    prassi.add_argument("--max-items", type=int)
    prassi.add_argument("--max-pages", type=int, help="maximum pages fetched per source (resumable via cursor)")
    prassi.add_argument("--full-backfill", action="store_true", help="ignore incremental early-stop on chronological listings")
    prassi.add_argument("--verify", action="store_true", help="run SQLite integrity check")
    prassi.add_argument("--loop", action="store_true", help="continuously update on schedule with optional HF publication")
    prassi.set_defaults(handler=_prassi_archive)
    from .lavoro_locali_archive import (
        DAIT_AMMINISTRATORI_CSVS,
        DEFAULT_DAIT_DATASETS as LAVORO_DEFAULT_DAIT_DATASETS,
    )

    lavoro_locali = sub.add_parser(
        "lavoro-locali",
        help="resume CNEL/ARAN collective bargaining metadata and DAIT local-government open data/statutes",
    )
    lavoro_locali.add_argument("destination", type=Path)
    lavoro_locali.add_argument(
        "--sources",
        nargs="+",
        choices=["cnel-ccnl", "cnel-aran-pa", "dait-amministratori", "dait-statuti"],
        default=["cnel-ccnl", "cnel-aran-pa", "dait-amministratori", "dait-statuti"],
    )
    lavoro_locali.add_argument("--cnel-types", nargs="+")
    lavoro_locali.add_argument(
        "--dait-datasets",
        nargs="+",
        choices=list(DAIT_AMMINISTRATORI_CSVS.keys()),
        default=list(LAVORO_DEFAULT_DAIT_DATASETS),
    )
    lavoro_locali.add_argument("--statuti-max-pages", type=int, default=5)
    lavoro_locali.add_argument(
        "--reset-statuti-cursor",
        action="store_true",
        help="reset saved dait-statuti page cursor and restart from page 0",
    )
    lavoro_locali.add_argument(
        "--cnel-timeout",
        type=float,
        help="read timeout in seconds for CNEL Open Data bulk JSON endpoints (default: 180)",
    )
    lavoro_locali.add_argument("--max-items", type=int)
    lavoro_locali.add_argument("--verify", action="store_true", help="run SQLite integrity check")
    lavoro_locali.add_argument("--loop", action="store_true", help="continuously update on schedule with optional HF publication")
    lavoro_locali.set_defaults(handler=_lavoro_locali_archive)
    from .regioni_archive import ALL_JURISDICTIONS, DEFAULT_JURISDICTIONS, DEFAULT_REQUEST_INTERVAL

    regioni = sub.add_parser(
        "regioni",
        help="resume regional and autonomous provincial legislation archives (Trento, Calabria, Toscana, Piemonte)",
    )
    regioni.add_argument("destination", type=Path)
    regioni.add_argument(
        "--jurisdictions",
        nargs="+",
        choices=ALL_JURISDICTIONS,
        default=list(DEFAULT_JURISDICTIONS),
    )
    regioni.add_argument("--since-year", type=int)
    regioni.add_argument("--until-year", type=int)
    regioni.add_argument("--max-items", type=int)
    regioni.add_argument("--verify", action="store_true", help="verify SHA-256 checksums of archived files")
    regioni.add_argument(
        "--reconcile-s3",
        type=Path,
        help="Optional Gazzetta archive path (read-only) for s3 URN reconciliation",
    )
    regioni.add_argument("--request-interval", type=float, default=DEFAULT_REQUEST_INTERVAL)
    regioni.add_argument("--loop", action="store_true", help="continuously update on schedule with optional HF publication")
    regioni.set_defaults(handler=_regioni_archive)
    act = sub.add_parser("gazzetta-act", help="acquire one original act, including historical acts")
    act.add_argument("url")
    act.add_argument("destination", type=Path)
    act.add_argument("--series", default="sg")
    act.set_defaults(handler=_gazzetta_act)
    embed = sub.add_parser("embed", help="generate or resume revision-pinned embeddings")
    embed.add_argument("--database", type=Path, required=True)
    embed.add_argument("--model", default="google/embeddinggemma-2")
    embed.add_argument("--revision")
    embed.add_argument("--dimensions", type=int)
    embed.add_argument("--batch-size", type=int, default=32)
    embed.add_argument("--inference-batch-size", type=int)
    embed.add_argument(
        "--precision", choices=["float32", "float16", "bfloat16"], default="float32"
    )
    embed.add_argument(
        "--storage-dtype", choices=["float32", "float16"], default="float32",
        help="vector storage dtype in SQLite (float16 halves index size and scan I/O)",
    )
    embed.set_defaults(handler=_embed)
    retrieve = sub.add_parser("retrieve", help="search passages with lexical, semantic or hybrid ranking")
    retrieve.add_argument("query")
    retrieve.add_argument("--database", type=Path, required=True)
    retrieve.add_argument("--mode", choices=["lexical", "semantic", "hybrid"],
                          help="default: benchmark selection, otherwise hybrid")
    retrieve.add_argument("--limit", type=int, default=10)
    retrieve.add_argument("--vigente-al")
    retrieve.add_argument("--include-unknown-dates", action="store_true")
    retrieve.add_argument("--source")
    retrieve.add_argument("--source-format", choices=["originale", "vigente", "multivigente"])
    retrieve.add_argument("--tipo")
    retrieve.set_defaults(handler=_retrieve)
    benchmark = sub.add_parser("benchmark", help="evaluate retrieval against checked article references")
    benchmark.add_argument("questions", type=Path)
    benchmark.add_argument("--database", type=Path, required=True)
    benchmark.add_argument("--mode", choices=["lexical", "semantic", "hybrid"], default="hybrid")
    benchmark.add_argument("--limit", type=int, default=10)
    benchmark.add_argument("--output", type=Path, required=True)
    benchmark.set_defaults(handler=_benchmark)
    compare = sub.add_parser("compare", help="compare lexical, Gemma and E5 retrieval on one fixed corpus")
    compare.add_argument("questions", type=Path)
    compare.add_argument("--database", type=Path, required=True)
    compare.add_argument("--output", type=Path, required=True)
    compare.set_defaults(handler=_compare)
    return parser


def _prepare(args):
    from .dataset import prepare_dataset
    _print(prepare_dataset(
        args.snapshot, args.destination, args.max_chars, index_only=args.index_only
    ), True)
    return 0


def _publish_hf(args: argparse.Namespace) -> int:
    from .hf_publish import INVALID_STAGE_EXIT_CODE, InvalidHfStage, publish_hf

    try:
        result = publish_hf(
            args.destination,
            snapshot=args.snapshot,
            normattiva_artifacts=args.normattiva_artifacts,
            gazzetta_archive=args.gazzetta_archive,
            eurlex_archive=args.eurlex_archive,
            parlamento_archive=args.parlamento_archive,
            giurisprudenza_archive=args.giurisprudenza_archive,
            regioni_archive=args.regioni_archive,
            prassi_archive=args.prassi_archive,
            lavoro_locali_archive=args.lavoro_locali_archive,
            include_openga=args.include_openga,
            normattiva_reference=args.normattiva_reference,
            max_chars=args.max_chars,
            dry_run=args.dry_run,
            reuse_stage=args.reuse_stage,
            repo_id=args.repo_id or os.getenv("HF_DATASET_REPO", "").strip(),
        )
    except InvalidHfStage as exc:
        print(exc, file=sys.stderr)
        return INVALID_STAGE_EXIT_CODE
    _print(result, True)
    return 0


def _sample(args):
    from .dataset import prepare_benchmark_sample
    _print(prepare_benchmark_sample(args.snapshot, args.questions, args.destination), True)
    return 0


def _gazzetta(args):
    from .gazzetta import collect
    inventory = collect(args.destination, args.since, args.until, tuple(args.series))
    _print({"acts": len(inventory["acts"]), "coverage": inventory["coverage"]}, True)
    return 0


def _gazzetta_archive(args):
    from .gazzetta_archive import (
        DEFAULT_TEXT_WORKERS,
        archive,
        compact_archive_db,
        drain_pending_acts,
        prune_http_cache,
    )

    if (
        getattr(args, "prune_http_cache", False)
        or getattr(args, "compact_db", False)
        or getattr(args, "drain_pending", False)
    ):
        report: dict[str, object] = {}
        if getattr(args, "drain_pending", False):
            text_workers = DEFAULT_TEXT_WORKERS if args.text_workers is None else args.text_workers
            report["drain_pending"] = drain_pending_acts(
                args.destination,
                max_acts=args.max_downloads,
                text_workers=text_workers,
            )
        if getattr(args, "prune_http_cache", False):
            report["prune_http_cache"] = prune_http_cache(args.destination)
        if getattr(args, "compact_db", False):
            report["compact_db"] = compact_archive_db(args.destination)
        if not args.loop and not args.verify and (
            args.max_downloads is None or getattr(args, "drain_pending", False)
        ):
            _print(report, True)
            return 0

    text_workers = DEFAULT_TEXT_WORKERS if args.text_workers is None else args.text_workers
    since_year = args.since_year if getattr(args, "since_year_explicit", False) else None
    source_since_years = _parse_source_since_years(getattr(args, "source_since_year", None))
    if args.loop:
        from .runner import run_gazzetta_archive_loop

        run_gazzetta_archive_loop(
            args.destination,
            since_year=since_year,
            until_year=args.until_year,
            kinds=tuple(args.kinds),
            source_filter=tuple(args.sources),
            source_since_years=source_since_years,
            max_downloads=args.max_downloads,
            verify=args.verify,
            pdf_workers=args.pdf_workers,
            text_workers=text_workers,
            normattiva_reference=args.normattiva_reference,
            ipv4_only=args.ipv4_only,
        )
        return 0
    if args.ipv4_only:
        from urllib3.util import connection

        connection.HAS_IPV6 = False
    result = archive(
        args.destination, since_year=since_year, until_year=args.until_year,
        kinds=tuple(args.kinds), source_filter=tuple(args.sources),
        source_since_years=source_since_years, max_downloads=args.max_downloads,
        verify=args.verify, pdf_workers=args.pdf_workers, text_workers=text_workers,
        normattiva_reference=args.normattiva_reference,
    )
    _print(result, True)
    return 1 if any(row["status"] in {"failed", "partial"} for row in result["windows"]) else 0


def _gazzetta_backfill_s3(args):
    from .gazzetta_archive import backfill_s3_metadata

    result = backfill_s3_metadata(args.destination, apply=bool(args.apply))
    _print(result, True)
    return 0


def _eurlex_archive(args):
    doc_types = tuple(args.types)
    if getattr(args, "include_corrigenda", False) and "COR" not in doc_types:
        doc_types = (*doc_types, "COR")
    include_repealed = bool(getattr(args, "include_repealed", False))
    if args.loop:
        from .runner import run_eurlex_archive_loop

        run_eurlex_archive_loop(
            args.destination,
            since_year=args.since_year,
            until_year=args.until_year,
            doc_types=doc_types,
            workers=args.workers,
            max_downloads=args.max_downloads,
            verify=args.verify,
            include_repealed=include_repealed,
        )
        return 0
    from .eurlex_archive import archive

    result = archive(
        args.destination,
        since_year=args.since_year,
        until_year=args.until_year,
        doc_types=doc_types,
        workers=args.workers,
        max_downloads=args.max_downloads,
        verify=args.verify,
        include_repealed=include_repealed,
    )
    _print(result, True)
    return 1 if any(row["status"] in {"failed", "partial"} for row in result["windows"]) else 0


def _parlamento_archive(args):
    if args.loop:
        from .runner import run_parlamento_archive_loop

        run_parlamento_archive_loop(
            args.destination,
            legislatures=tuple(args.legislatures),
            sources=tuple(args.sources),
            max_items=args.max_items,
            verify=args.verify,
            normattiva_reference=args.normattiva_reference,
        )
        return 0
    from .parlamento_archive import archive

    result = archive(
        args.destination,
        legislatures=tuple(args.legislatures),
        sources=tuple(args.sources),
        max_items=args.max_items,
        resume_from_id_fase=args.resume_from_id_fase,
        reset_cursor=args.reset_cursor,
        verify=args.verify,
        normattiva_reference=args.normattiva_reference,
    )
    _print(result, True)
    return 1 if result["errors"] else 0


def _giurisprudenza_archive(args):
    if args.loop:
        from .runner import run_giurisprudenza_archive_loop

        run_giurisprudenza_archive_loop(
            args.destination,
            sources=tuple(args.sources),
            corte_partitions=tuple(args.corte_partitions),
            hudoc_language=args.hudoc_language,
            max_items=args.max_items,
            verify=args.verify,
            normattiva_reference=args.normattiva_reference,
        )
        return 0
    from .giurisprudenza_archive import archive

    result = archive(
        args.destination,
        sources=tuple(args.sources),
        corte_partitions=tuple(args.corte_partitions),
        max_items=args.max_items,
        verify=args.verify,
        normattiva_reference=args.normattiva_reference,
        hudoc_language=args.hudoc_language,
        reset_cursor=args.reset_cursor,
    )
    _print(result, True)
    return 1 if result["errors"] else 0


def _prassi_archive(args):
    if args.loop:
        from .runner import run_prassi_archive_loop

        run_prassi_archive_loop(
            args.destination,
            sources=tuple(args.sources),
            max_items=args.max_items,
            max_pages=args.max_pages,
            full_backfill=args.full_backfill,
            verify=args.verify,
        )
        return 0
    from .prassi_archive import archive

    result = archive(
        args.destination,
        sources=tuple(args.sources),
        max_items=args.max_items,
        max_pages=args.max_pages,
        full_backfill=args.full_backfill,
        verify=args.verify,
    )
    _print(result, True)
    return 1 if result["errors"] else 0


def _lavoro_locali_archive(args):
    from .lavoro_locali_archive import DEFAULT_CNEL_TIMEOUT, archive

    cnel_timeout: tuple[float, float] = (
        (DEFAULT_CNEL_TIMEOUT[0], float(args.cnel_timeout))
        if args.cnel_timeout is not None
        else DEFAULT_CNEL_TIMEOUT
    )
    if args.loop:
        from .runner import run_lavoro_locali_archive_loop

        run_lavoro_locali_archive_loop(
            args.destination,
            sources=tuple(args.sources),
            cnel_types=tuple(args.cnel_types) if args.cnel_types else None,
            dait_datasets=tuple(args.dait_datasets),
            statuti_max_pages=args.statuti_max_pages,
            cnel_timeout=cnel_timeout,
            max_items=args.max_items,
            verify=args.verify,
        )
        return 0
    result = archive(
        args.destination,
        sources=tuple(args.sources),
        cnel_types=tuple(args.cnel_types) if args.cnel_types else None,
        dait_datasets=tuple(args.dait_datasets),
        statuti_max_pages=args.statuti_max_pages,
        reset_statuti_cursor=args.reset_statuti_cursor,
        cnel_timeout=cnel_timeout,
        max_items=args.max_items,
        verify=args.verify,
    )
    _print(result, True)
    return 1 if result["errors_this_run"] else 0


def _regioni_archive(args):
    if args.loop:
        from .runner import run_regioni_archive_loop

        run_regioni_archive_loop(
            args.destination,
            jurisdictions=tuple(args.jurisdictions),
            since_year=args.since_year,
            until_year=args.until_year,
            max_items=args.max_items,
            verify=args.verify,
            reconcile_s3=args.reconcile_s3,
            request_interval=args.request_interval,
        )
        return 0
    from .dataset import write_json
    from .regioni_archive import archive, reconcile_with_s3

    result = archive(
        args.destination,
        jurisdictions=tuple(args.jurisdictions),
        since_year=args.since_year,
        until_year=args.until_year,
        max_items=args.max_items,
        verify=args.verify,
        request_interval=args.request_interval,
    )
    if args.reconcile_s3:
        result["reconcile_s3"] = reconcile_with_s3(args.destination, args.reconcile_s3, apply=True)
        result["totals"]["acts_reconciled_s3"] = result["reconcile_s3"]["reconciled_total"]
        write_json(args.destination / "archive-status.json", result)
    _print(result, True)
    return 1 if result["errors"] else 0


def _gazzetta_act(args):
    from .dataset import load_json, write_json
    from .gazzetta import Collector, SERIES, official_url
    if args.series not in SERIES:
        raise ValueError("unknown Gazzetta series")
    inventory = load_json(args.destination / "inventory.json", {"schema_version": 1, "acts": {}})
    source = Collector(args.destination).acquire_act(args.url, args.series)
    inventory["acts"][official_url(args.url)] = source
    write_json(args.destination / "inventory.json", inventory)
    _print(source, True)
    return 0


def _embed(args):
    from .retrieval import Encoder, build_embeddings
    encoder = Encoder(
        args.model, args.revision, args.dimensions,
        inference_batch_size=args.inference_batch_size, precision=args.precision,
        storage_dtype=args.storage_dtype,
    )
    _print(build_embeddings(args.database, encoder, args.batch_size), True)
    return 0


def _retrieve(args):
    from .retrieval import search
    mode = args.mode
    if mode is None:
        with _connect(args.database) as db:
            selected = db.execute("SELECT value FROM index_meta WHERE key='preferred_mode'").fetchone()
        mode = selected[0] if selected else "hybrid"
    rows = search(args.database, args.query, mode=mode, limit=args.limit,
                  vigente_al=args.vigente_al, source=args.source, tipo=args.tipo,
                  include_unknown=args.include_unknown_dates, source_format=args.source_format)
    _print(rows, True)
    return 0 if rows else 1


def _benchmark(args):
    from .dataset import write_json
    from .retrieval import evaluate
    result = evaluate(args.database, args.questions, mode=args.mode, limit=args.limit)
    write_json(args.output, result)
    _print({key: value for key, value in result.items() if key != "details"}, True)
    return 0


def _compare(args):
    from .retrieval import compare_models
    selection = compare_models(args.database, args.questions, args.output)
    _print(selection["winner"], True)
    return 0


def main(argv: list[str] | None = None) -> int:
    try:
        arguments = sys.argv[1:] if argv is None else argv
        if arguments[:2] == ["normattiva", "history"]:
            from .history import history_cli

            return history_cli(arguments[2:])
        args = build_parser().parse_args(arguments)
        return args.handler(args)
    except (OSError, sqlite3.Error, json.JSONDecodeError, ValueError, ImportError) as exc:
        print(exc, file=sys.stderr)
        return 2

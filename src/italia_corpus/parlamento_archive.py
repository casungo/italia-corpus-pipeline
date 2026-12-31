"""Resumable archive of Italian parliamentary legislative works (Senato & Camera).

Verified official structured endpoints:
- Senato SPARQL (OSR ontology): https://dati.senato.it/sparql
- Senato Akoma Ntoso Bulk Data (GitHub): SenatoDellaRepubblica/AkomaNtosoBulkData
- Camera ELI-DL Lab SPARQL (bicameral consolidated graph, active replacement while
  https://dati.camera.it/sparql is suspended for maintenance until 25 Jan 2027):
  https://dati.camera.it/eli-dl-lab/parl-consolidato/query

Only structured data (RDF/SPARQL JSON, Akoma Ntoso XML) and official metadata/links
are stored. PDF-only dossiers are recorded as metadata + official URL with
``text_complete=False`` and ``format="pdf"``; no PDF parsing or OCR is performed.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import re
import sqlite3
import subprocess
import tempfile
import time
import xml.etree.ElementTree as ET
from collections.abc import Iterator
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Literal

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from .archive_files import archive_sha256, matches_archive_size
from .dataset import write_json
from .source_conditions import SOURCE_CONDITIONS_TEXT

logger = logging.getLogger(__name__)

SENATO_SPARQL_URL = "https://dati.senato.it/sparql"
CAMERA_ELIDL_SPARQL_URL = "https://dati.camera.it/eli-dl-lab/parl-consolidato/query"
CAMERA_LEGACY_SPARQL_URL = "https://dati.camera.it/sparql"
SENATO_AKN_REPO = "https://github.com/SenatoDellaRepubblica/AkomaNtosoBulkData.git"
SENATO_AKN_RAW_BASE = (
    "https://raw.githubusercontent.com/SenatoDellaRepubblica/AkomaNtosoBulkData/master"
)

ALL_SOURCES = ("camera-elidl", "senato-sparql", "senato-akn")
DEFAULT_SOURCES = ("camera-elidl", "senato-sparql", "senato-akn")
DEFAULT_LEGISLATURES = (19,)
DEFAULT_AKN_DOC_TYPES = ("ddlpres", "ddlcomm", "ddlmess", "emend", "emendc", "resaula", "sommcomm")
DEFAULT_TIMEOUT = 30.0
DEFAULT_REQUEST_INTERVAL = 0.2
DEFAULT_SPARQL_PAGE_SIZE = 500
DEFAULT_SENATO_VOTES_PAGE_SIZE = 200

_DATE_RE = re.compile(r"(\d{4}-\d{2}-\d{2})")
_DD_MM_YYYY_RE = re.compile(r"^(\d{2})/(\d{2})/(\d{4})$")
_SENATO_DDL_ID_RE = re.compile(r"/ddl/(\d+)$")
_NORMATTIVA_URN_RE = re.compile(r"urn:nir:stato:[a-z0-9._-]+:\d{4}-\d{2}-\d{2};[^\s?#]+", re.I)

PARLAMENTO_SOURCE_CONDITIONS = (
    SOURCE_CONDITIONS_TEXT.rstrip()
    + "\n\n## Lavori parlamentari (Parlamento italiano)\n\n"
    "- Senato della Repubblica — Open Data & SPARQL: https://dati.senato.it/ (CC BY 4.0)\n"
    "- Senato della Repubblica — AkomaNtosoBulkData: "
    "https://github.com/SenatoDellaRepubblica/AkomaNtosoBulkData\n"
    "- Camera dei deputati — Laboratorio ELI-DL: https://dati.camera.it/eli-dl-lab/ "
    "(endpoint attivo mentre https://dati.camera.it/sparql e' in manutenzione fino al 25/01/2027)\n"
    "- Dossier di studio: archiviati come metadati e link ufficiali; nessun testo estratto da PDF.\n"
)


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _normalize_iso_date(value: str | None) -> str | None:
    if not value:
        return None
    raw = value.strip()
    if match := _DATE_RE.search(raw):
        return match.group(1)
    if match := _DD_MM_YYYY_RE.match(raw):
        day, month, year = match.groups()
        return f"{year}-{month}-{day}"
    return None


def _build_session(github_token: str | None = None) -> requests.Session:
    session = requests.Session()
    retry = Retry(
        total=3,
        backoff_factor=0.6,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=("GET", "HEAD"),
        raise_on_status=False,
    )
    adapter = HTTPAdapter(max_retries=retry, pool_connections=8, pool_maxsize=8)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    headers = {"User-Agent": "italia-corpus-parlamento/1.0"}
    if github_token:
        headers["Authorization"] = f"Bearer {github_token}"
    session.headers.update(headers)
    return session


def _ensure_sync_state_cursor_column(db: sqlite3.Connection) -> None:
    cols = {row[1] for row in db.execute("PRAGMA table_info(sync_state)")}
    if "cursor" not in cols:
        db.execute("ALTER TABLE sync_state ADD COLUMN cursor TEXT")


def _upsert_sync_state(
    db: sqlite3.Connection,
    source: str,
    legislature: int,
    status: str,
    items_count: int,
    error: str | None = None,
    cursor: str | None = None,
) -> None:
    db.execute(
        """
        INSERT OR REPLACE INTO sync_state (
            source, legislature, status, checked_at, items_count, error, cursor
        ) VALUES (?,?,?,?,?,?,?)
        """,
        (source, legislature, status, _utc_now(), items_count, error, cursor),
    )


def _load_akn_resume_cursor(db: sqlite3.Connection, legislature: int) -> tuple[int | None, bool]:
    """Return ``(id_fase, inclusive)`` to resume ``senato-akn`` for ``legislature``."""
    row = db.execute(
        "SELECT status, cursor FROM sync_state WHERE source='senato-akn' AND legislature=?",
        (legislature,),
    ).fetchone()
    if not row:
        return None, True
    status = str(row["status"] or "")
    raw_cursor = row["cursor"]
    if not raw_cursor or status not in {"in_progress", "partial", "paused", "failed"}:
        return None, True
    try:
        parsed = json.loads(str(raw_cursor))
        if isinstance(parsed, dict):
            if parsed.get("resume_from_id_fase") is not None:
                return int(str(parsed["resume_from_id_fase"])), True
            if parsed.get("last_completed_id_fase") is not None:
                return int(str(parsed["last_completed_id_fase"])), False
        elif isinstance(parsed, int):
            return parsed, True
    except (TypeError, ValueError, json.JSONDecodeError):
        val = str(raw_cursor).strip()
        if val.isdigit():
            return int(val), True
    return None, True


def _init_db(db_path: Path) -> sqlite3.Connection:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(db_path)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA journal_mode=WAL")
    db.execute("PRAGMA synchronous=NORMAL")
    db.execute("PRAGMA foreign_keys=ON")
    db.executescript(
        """
        CREATE TABLE IF NOT EXISTS sync_state (
            source TEXT NOT NULL,
            legislature INTEGER NOT NULL,
            status TEXT NOT NULL,
            checked_at TEXT NOT NULL,
            items_count INTEGER NOT NULL DEFAULT 0,
            error TEXT,
            cursor TEXT,
            PRIMARY KEY (source, legislature)
        );

        CREATE TABLE IF NOT EXISTS bills (
            bill_id TEXT PRIMARY KEY,
            source TEXT NOT NULL,
            legislature INTEGER NOT NULL,
            chamber TEXT,
            act_number TEXT,
            id_fase TEXT,
            id_ddl TEXT,
            title TEXT,
            short_title TEXT,
            status TEXT,
            nature TEXT,
            initiative TEXT,
            presentation_date TEXT,
            status_date TEXT,
            approved_law_number TEXT,
            approved_law_date TEXT,
            normattiva_urn TEXT,
            normattiva_in_corpus INTEGER NOT NULL DEFAULT 0,
            official_url TEXT,
            related_urls_json TEXT,
            iter_json TEXT,
            dossiers_json TEXT,
            metadata_json TEXT,
            updated_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS votes (
            vote_id TEXT PRIMARY KEY,
            source TEXT NOT NULL,
            legislature INTEGER NOT NULL,
            bill_id TEXT,
            vote_date TEXT,
            label TEXT,
            vote_type TEXT,
            outcome TEXT,
            present_count INTEGER,
            voters_count INTEGER,
            favor_count INTEGER,
            against_count INTEGER,
            majority_threshold INTEGER,
            session_uri TEXT,
            metadata_json TEXT,
            updated_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS akn_documents (
            doc_id TEXT PRIMARY KEY,
            legislature INTEGER NOT NULL,
            id_fase TEXT NOT NULL,
            doc_type TEXT NOT NULL,
            filename TEXT NOT NULL,
            relative_path TEXT NOT NULL,
            sha256 TEXT NOT NULL,
            size_bytes INTEGER NOT NULL,
            source_url TEXT NOT NULL,
            frbr_uri TEXT,
            text_excerpt TEXT,
            text_complete INTEGER NOT NULL DEFAULT 1,
            status TEXT NOT NULL DEFAULT 'complete',
            error TEXT,
            updated_at TEXT NOT NULL
        );

        CREATE INDEX IF NOT EXISTS idx_bills_leg ON bills (legislature, source);
        CREATE INDEX IF NOT EXISTS idx_bills_urn ON bills (normattiva_urn);
        CREATE INDEX IF NOT EXISTS idx_akn_fase ON akn_documents (legislature, id_fase);
        """
    )
    _ensure_sync_state_cursor_column(db)
    db.commit()
    return db


def load_normattiva_urns(normattiva_reference: Path | None) -> set[str]:
    """Load known Normattiva URNs from the exported identities or a legacy index."""
    if normattiva_reference is None:
        return set()
    ref = Path(normattiva_reference)
    from .hf_publish import IDENTITY_FILE, normattiva_identity_index

    identities = ref if ref.name == IDENTITY_FILE else ref / IDENTITY_FILE
    if identities.is_file():
        try:
            return {
                urn.casefold()
                for urns in normattiva_identity_index(identities).values()
                for urn in urns
            }
        except (OSError, ValueError) as exc:
            logger.warning("Failed reading %s: %s", identities, exc)

    index_candidates = [ref] if ref.is_file() and ref.name == "urn-index.json" else [
        ref / "urn-index.json",
        ref / "artifacts" / "urn-index.json",
    ]
    for candidate in index_candidates:
        if candidate.is_file():
            try:
                data = json.loads(candidate.read_text(encoding="utf-8"))
                docs = data.get("documents") if isinstance(data, dict) else None
                if isinstance(docs, dict):
                    return {str(u).casefold() for u in docs}
            except (OSError, json.JSONDecodeError) as exc:
                logger.warning("Failed reading %s: %s", candidate, exc)

    db_candidates = [ref] if ref.is_file() and ref.suffix == ".sqlite" else [
        ref / "corpus.sqlite",
        ref / "artifacts" / "corpus.sqlite",
    ]
    for candidate in db_candidates:
        if candidate.is_file():
            try:
                uri = f"file:{candidate.as_posix()}?mode=ro"
                with sqlite3.connect(uri, uri=True) as ro_db:
                    return {
                        str(row[0]).casefold()
                        for row in ro_db.execute("SELECT urn FROM documents")
                        if row[0]
                    }
            except sqlite3.Error as exc:
                logger.warning("Failed reading %s in read-only mode: %s", candidate, exc)
    return set()


def refresh_normattiva_membership(
    db: sqlite3.Connection, table: Literal["bills", "norm_links"], known_urns: set[str]
) -> None:
    if not known_urns:
        return
    changes = []
    for rowid, urn, in_corpus in db.execute(
        f"SELECT rowid, normattiva_urn, normattiva_in_corpus FROM {table}"
    ):
        matches = int(bool(urn and urn.casefold() in known_urns))
        if matches != in_corpus:
            changes.append((matches, rowid))
    db.executemany(f"UPDATE {table} SET normattiva_in_corpus=? WHERE rowid=?", changes)
    db.commit()


def build_law_urn(law_date: str | None, law_number: str | None) -> str | None:
    """Build a canonical urn:nir:stato:legge:YYYY-MM-DD;N when both date and number are valid."""
    iso = _normalize_iso_date(law_date)
    if not iso or not law_number:
        return None
    cleaned_num = re.sub(r"\s+", "", str(law_number)).strip()
    if not cleaned_num or not re.fullmatch(r"\d+[a-zA-Z0-9-]*", cleaned_num):
        return None
    return f"urn:nir:stato:legge:{iso};{cleaned_num}"


def _extract_akn_summary(xml_bytes: bytes) -> tuple[str | None, str]:
    """Extract FRBRuri and plain-text preview from a Senato Akoma Ntoso XML file."""
    root = ET.fromstring(xml_bytes)
    frbr_uri: str | None = None
    for elem in root.iter():
        tag = elem.tag.rsplit("}", 1)[-1]
        if tag == "FRBRuri" and elem.attrib.get("value"):
            frbr_uri = elem.attrib["value"].strip()
            break
    body_chunks: list[str] = []
    for elem in root.iter():
        tag = elem.tag.rsplit("}", 1)[-1]
        if tag in {"body", "mainBody", "amendmentBody", "debateBody"}:
            text = " ".join(" ".join(elem.itertext()).split())
            if text:
                body_chunks.append(text)
            break
    if not body_chunks:
        text = " ".join(" ".join(root.itertext()).split())
        if text:
            body_chunks.append(text)
    excerpt = "\n".join(body_chunks)[:2000]
    return frbr_uri, excerpt


def _senato_dossier_links(legislature: int, id_ddl: str | None, id_fase: str | None) -> list[dict[str, Any]]:
    """Build official Senato scheda/dossier metadata links (never downloading PDFs)."""
    links: list[dict[str, Any]] = []
    if id_ddl:
        links.append(
            {
                "kind": "scheda_ddl_senato",
                "format": "html",
                "text_complete": False,
                "url": f"https://www.senato.it/leg/{legislature}/BGT/Schede/Ddliter/{id_ddl}.htm",
            }
        )
    if id_fase:
        links.append(
            {
                "kind": "dossier_servizio_studi_senato",
                "format": "pdf",
                "text_complete": False,
                "url": f"https://www.senato.it/leg/{legislature}/BGT/Schede/Ddliter/dossier/{id_fase}_dossier.htm",
            }
        )
    return links


class ParlamentoClient:
    """HTTP client for Senato SPARQL, Camera ELI-DL SPARQL, and Senato AKN GitHub."""

    def __init__(
        self,
        *,
        session: requests.Session | None = None,
        timeout: float = DEFAULT_TIMEOUT,
        request_interval: float = DEFAULT_REQUEST_INTERVAL,
        github_token: str | None = None,
    ) -> None:
        token = github_token or os.getenv("GITHUB_TOKEN", "").strip() or None
        self.session = session or _build_session(token)
        self.timeout = timeout
        self.request_interval = request_interval
        self._last_request = 0.0
        self._akn_paths: dict[str, list[str]] | None = None

    def _pace(self) -> None:
        if self.request_interval <= 0:
            return
        elapsed = time.monotonic() - self._last_request
        if elapsed < self.request_interval:
            time.sleep(self.request_interval - elapsed)
        self._last_request = time.monotonic()

    def sparql_query(self, endpoint: str, query: str) -> list[dict[str, str]]:
        self._pace()
        params = {"query": query}
        if endpoint == SENATO_SPARQL_URL:
            params["format"] = "application/sparql-results+json"
        response = self.session.get(
            endpoint,
            params=params,
            headers={"Accept": "application/sparql-results+json"},
            timeout=self.timeout,
        )
        response.raise_for_status()
        payload = response.json()
        bindings = payload.get("results", {}).get("bindings", [])
        return [
            {key: str(val.get("value", "")) for key, val in row.items()}
            for row in bindings
        ]

    def fetch_camera_elidl_processes(
        self,
        legislature: int,
        *,
        limit: int | None = None,
        offset: int = 0,
        page_size: int = DEFAULT_SPARQL_PAGE_SIZE,
    ) -> list[dict[str, Any]]:
        """Query bicameral LegislativeProcess + activities + LegalResource from Camera ELI-DL Lab.

        When ``limit`` is ``None``, explicitly paginates with ``LIMIT``/``OFFSET`` until exhausted.
        """
        term_uri = f"https://dati.camera.it/vocab/legislatura/{legislature}"
        grouped: dict[str, dict[str, Any]] = {}
        current_offset = int(offset)
        effective_page_size = max(1, int(page_size))

        while True:
            if limit is not None:
                remaining = int(limit) - len(grouped)
                if remaining <= 0:
                    break
                batch_limit = min(effective_page_size, remaining)
            else:
                batch_limit = effective_page_size

            query = f"""
        PREFIX eli-dl: <http://data.europa.eu/eli/eli-draft-legislation-ontology#>
        PREFIX rdfs: <http://www.w3.org/2000/01/rdf-schema#>
        SELECT ?proc ?procId ?title ?status ?procType ?legalResource ?normattivaUrl ?subject ?presentationDate
        WHERE {{
          {{
            SELECT ?proc ?procId WHERE {{
              ?proc a eli-dl:LegislativeProcess ;
                    eli-dl:parliamentary_term <{term_uri}> .
              OPTIONAL {{ ?proc eli-dl:process_id ?procId }}
            }}
            ORDER BY ?procId ?proc
            OFFSET {current_offset}
            LIMIT {batch_limit}
          }}
          OPTIONAL {{ ?proc eli-dl:process_title ?title }}
          OPTIONAL {{ ?proc eli-dl:process_status ?status }}
          OPTIONAL {{ ?proc eli-dl:process_type ?procType }}
          OPTIONAL {{ ?proc eli-dl:is_subject_of ?subject }}
          OPTIONAL {{
            ?firstReading eli-dl:forms_part_of ?proc ;
                          eli-dl:activity_order ?readingOrder ;
                          eli-dl:activity_start_date ?presentationDate .
            FILTER (?readingOrder = 1)
          }}
          OPTIONAL {{
            ?act eli-dl:forms_part_of ?proc ;
                 eli-dl:created_a_realization_of_legal_resource ?legalResource .
            OPTIONAL {{ ?legalResource rdfs:seeAlso ?normattivaUrl }}
          }}
        }}
        """
            rows = self.sparql_query(CAMERA_ELIDL_SPARQL_URL, query)
            if not rows:
                break
            page_procs: set[str] = set()
            new_procs = 0
            for row in rows:
                proc_uri = row.get("proc", "")
                if not proc_uri:
                    continue
                page_procs.add(proc_uri)
                entry = grouped.get(proc_uri)
                if entry is None:
                    new_procs += 1
                    entry = {
                        "bill_id": f"camera-elidl:{legislature}:{row.get('procId') or proc_uri.rsplit('/', 1)[-1]}",
                        "proc_uri": proc_uri,
                        "legislature": legislature,
                        "chamber": "C",
                        "act_number": row.get("procId") or None,
                        "id_fase": None,
                        "title": row.get("title") or None,
                        "status": (row.get("status") or "").rsplit("/", 1)[-1] or None,
                        "nature": (row.get("procType") or "").rsplit("/", 1)[-1] or None,
                        "presentation_date": None,
                        "normattiva_urn": None,
                        "official_url": proc_uri,
                        "related_urls": [],
                    }
                    grouped[proc_uri] = entry

                if presentation := _normalize_iso_date(row.get("presentationDate")):
                    previous = entry["presentation_date"]
                    entry["presentation_date"] = min(previous, presentation) if previous else presentation

                subj = row.get("subject", "")
                if subj and subj not in entry["related_urls"]:
                    entry["related_urls"].append(subj)
                    if "uri-res/N2Ls?urn:camera-it:" in subj and entry["official_url"] == proc_uri:
                        entry["official_url"] = subj
                    if match := _SENATO_DDL_ID_RE.search(subj):
                        entry["id_fase"] = match.group(1)
                        entry["chamber"] = "B"

                legal_resource = row.get("legalResource") or None
                if legal_resource and not entry["normattiva_urn"]:
                    if not _NORMATTIVA_URN_RE.match(legal_resource):
                        normattiva_url = row.get("normattivaUrl", "")
                        if m := _NORMATTIVA_URN_RE.search(normattiva_url):
                            legal_resource = m.group(0)
                    entry["normattiva_urn"] = legal_resource

            current_offset += batch_limit
            if limit is not None or len(page_procs) < batch_limit or new_procs == 0:
                break
        return list(grouped.values())

    def fetch_camera_elidl_decisions(
        self,
        legislature: int,
        *,
        limit: int | None = None,
        offset: int = 0,
        page_size: int = DEFAULT_SPARQL_PAGE_SIZE,
    ) -> list[dict[str, Any]]:
        """Query final legislative decisions (votes/adoptions) from Camera ELI-DL Lab.

        When ``limit`` is ``None``, explicitly paginates with ``LIMIT``/``OFFSET`` until exhausted.
        """
        term_uri = f"https://dati.camera.it/vocab/legislatura/{legislature}"
        out: list[dict[str, Any]] = []
        seen_ids: set[str] = set()
        current_offset = int(offset)
        effective_page_size = max(1, int(page_size))

        while True:
            if limit is not None:
                remaining = int(limit) - len(out)
                if remaining <= 0:
                    break
                batch_limit = min(effective_page_size, remaining)
            else:
                batch_limit = effective_page_size

            query = f"""
        PREFIX eli-dl: <http://data.europa.eu/eli/eli-draft-legislation-ontology#>
        SELECT ?dec ?act ?proc ?procId ?date ?actType ?outcome
        WHERE {{
          ?dec a eli-dl:Decision ;
               eli-dl:forms_part_of ?act .
          ?act eli-dl:forms_part_of ?proc .
          ?proc eli-dl:parliamentary_term <{term_uri}> .
          OPTIONAL {{ ?proc eli-dl:process_id ?procId }}
          OPTIONAL {{ ?dec eli-dl:activity_date ?date }}
          OPTIONAL {{ ?dec eli-dl:had_activity_type ?actType }}
          OPTIONAL {{ ?dec eli-dl:decision_outcome ?outcome }}
        }}
        ORDER BY DESC(?date)
        OFFSET {current_offset}
        LIMIT {batch_limit}
        """
            rows = self.sparql_query(CAMERA_ELIDL_SPARQL_URL, query)
            if not rows:
                break
            new_count = 0
            for row in rows:
                dec_uri = row.get("dec", "")
                if not dec_uri:
                    continue
                vote_id = f"camera-elidl:{dec_uri}"
                if vote_id in seen_ids:
                    continue
                seen_ids.add(vote_id)
                new_count += 1
                proc_id = row.get("procId") or row.get("proc", "").rsplit("/", 1)[-1]
                out.append(
                    {
                        "vote_id": vote_id,
                        "legislature": legislature,
                        "bill_id": f"camera-elidl:{legislature}:{proc_id}" if proc_id else None,
                        "vote_date": _normalize_iso_date(row.get("date")),
                        "label": (row.get("actType") or "").rsplit("/", 1)[-1] or "decision",
                        "vote_type": (row.get("actType") or "").rsplit("/", 1)[-1] or None,
                        "outcome": (row.get("outcome") or "").rsplit("/", 1)[-1] or None,
                        "session_uri": row.get("act") or None,
                        "metadata": row,
                    }
                )
            current_offset += batch_limit
            if limit is not None or len(rows) < batch_limit or new_count == 0:
                break
        return out

    def fetch_senato_ddls(
        self,
        legislature: int,
        *,
        limit: int | None = None,
        offset: int = 0,
        page_size: int = DEFAULT_SPARQL_PAGE_SIZE,
    ) -> list[dict[str, Any]]:
        """Query Senato DDL metadata from https://dati.senato.it/sparql.

        Uses keyset pagination on ``osr:idFase`` to avoid Virtuoso's 10,000-row
        ``OFFSET`` ceiling on large historical legislatures (e.g. 13, 14).
        """
        results: list[dict[str, Any]] = []
        seen_ids: set[str] = set()
        last_id_fase: int | None = None
        first_offset = int(offset)
        effective_page_size = max(1, int(page_size))

        while True:
            if limit is not None:
                remaining = int(limit) - len(results)
                if remaining <= 0:
                    break
                batch_limit = min(effective_page_size, remaining)
            else:
                batch_limit = effective_page_size

            keyset_filter = (
                f"FILTER (?idFase > {last_id_fase})" if last_id_fase is not None else ""
            )
            offset_clause = f"OFFSET {first_offset}" if last_id_fase is None and first_offset > 0 else ""

            query = f"""
        PREFIX osr: <http://dati.senato.it/osr/>
        PREFIX owl: <http://www.w3.org/2002/07/owl#>
        SELECT ?ddl ?idFase ?idDdl ?fase ?ramo ?titolo ?titoloBreve ?stato ?natura
               ?iniziativa ?dataPres ?dataStato ?numeroLegge ?dataLegge ?sameAs
        WHERE {{
          ?ddl a osr:Ddl ;
               osr:legislatura {int(legislature)} ;
               osr:idFase ?idFase ;
               osr:fase ?fase ;
               osr:titolo ?titolo .
          OPTIONAL {{ ?ddl osr:idDdl ?idDdl }}
          OPTIONAL {{ ?ddl osr:ramo ?ramo }}
          OPTIONAL {{ ?ddl osr:titoloBreve ?titoloBreve }}
          OPTIONAL {{ ?ddl osr:statoDdl ?stato }}
          OPTIONAL {{ ?ddl osr:natura ?natura }}
          OPTIONAL {{ ?ddl osr:descrIniziativa ?iniziativa }}
          OPTIONAL {{ ?ddl osr:dataPresentazione ?dataPres }}
          OPTIONAL {{ ?ddl osr:dataStatoDdl ?dataStato }}
          OPTIONAL {{ ?ddl osr:numeroLegge ?numeroLegge }}
          OPTIONAL {{ ?ddl osr:dataLegge ?dataLegge }}
          OPTIONAL {{ ?ddl owl:sameAs ?sameAs }}
          {keyset_filter}
        }}
        ORDER BY ASC(?idFase)
        {offset_clause}
        LIMIT {batch_limit}
        """
            rows = self.sparql_query(SENATO_SPARQL_URL, query)
            if not rows:
                break
            new_count = 0
            page_max_id_fase: int | None = last_id_fase
            for row in rows:
                id_fase = row.get("idFase", "").strip()
                if not id_fase:
                    continue
                if id_fase.isdigit():
                    num_id = int(id_fase)
                    if page_max_id_fase is None or num_id > page_max_id_fase:
                        page_max_id_fase = num_id
                bill_id = f"senato:{legislature}:{id_fase}"
                if bill_id in seen_ids:
                    continue
                seen_ids.add(bill_id)
                new_count += 1
                id_ddl = row.get("idDdl") or None
                law_num = row.get("numeroLegge") or None
                law_date = _normalize_iso_date(row.get("dataLegge"))
                urn = build_law_urn(law_date, law_num)
                related = [u for u in (row.get("ddl"), row.get("sameAs")) if u]
                results.append(
                    {
                        "bill_id": bill_id,
                        "legislature": legislature,
                        "chamber": row.get("ramo") or "S",
                        "act_number": row.get("fase") or None,
                        "id_fase": id_fase,
                        "id_ddl": id_ddl,
                        "title": row.get("titolo") or None,
                        "short_title": row.get("titoloBreve") or None,
                        "status": row.get("stato") or None,
                        "nature": row.get("natura") or None,
                        "initiative": row.get("iniziativa") or None,
                        "presentation_date": _normalize_iso_date(row.get("dataPres")),
                        "status_date": _normalize_iso_date(row.get("dataStato")),
                        "approved_law_number": law_num,
                        "approved_law_date": law_date,
                        "normattiva_urn": urn,
                        "official_url": f"https://www.senato.it/leg/{legislature}/BGT/Schede/Ddliter/{id_ddl or id_fase}.htm",
                        "related_urls": related,
                        "dossiers": _senato_dossier_links(legislature, id_ddl, id_fase),
                        "metadata": row,
                    }
                )
            if (
                limit is not None
                or len(rows) < batch_limit
                or new_count == 0
                or page_max_id_fase is None
                or page_max_id_fase == last_id_fase
            ):
                break
            last_id_fase = page_max_id_fase
        return results

    def fetch_senato_votes(
        self,
        legislature: int,
        *,
        limit: int | None = None,
        offset: int = 0,
        page_size: int = DEFAULT_SENATO_VOTES_PAGE_SIZE,
    ) -> list[dict[str, Any]]:
        """Query Senato roll-call / assembly votes from https://dati.senato.it/sparql.

        Uses keyset pagination on ``STR(?vot)`` to avoid Virtuoso's 10,000-row
        ``OFFSET`` ceiling (e.g. legislature 17 has >17,000 votes).
        """
        out: list[dict[str, Any]] = []
        seen_ids: set[str] = set()
        last_vot_uri: str | None = None
        first_offset = int(offset)
        effective_page_size = max(1, int(page_size))

        while True:
            if limit is not None:
                remaining = int(limit) - len(out)
                if remaining <= 0:
                    break
                batch_limit = min(effective_page_size, remaining)
            else:
                batch_limit = effective_page_size

            if last_vot_uri is not None:
                escaped = last_vot_uri.replace("\\", "\\\\").replace('"', '\\"')
                keyset_filter = f'FILTER (STR(?vot) > "{escaped}")'
            else:
                keyset_filter = ""
            offset_clause = f"OFFSET {first_offset}" if last_vot_uri is None and first_offset > 0 else ""

            query = f"""
        PREFIX osr: <http://dati.senato.it/osr/>
        PREFIX rdfs: <http://www.w3.org/2000/01/rdf-schema#>
        SELECT ?vot ?label ?tipo ?seduta ?presenti ?votanti ?favorevoli ?contrari ?maggioranza ?data
        WHERE {{
          ?vot a osr:Votazione ;
               osr:seduta ?seduta .
          ?seduta osr:legislatura {int(legislature)} .
          OPTIONAL {{ ?vot rdfs:label ?label }}
          OPTIONAL {{ ?vot osr:tipoVotazione ?tipo }}
          OPTIONAL {{ ?vot osr:presenti ?presenti }}
          OPTIONAL {{ ?vot osr:votanti ?votanti }}
          OPTIONAL {{ ?vot osr:favorevoli ?favorevoli }}
          OPTIONAL {{ ?vot osr:contrari ?contrari }}
          OPTIONAL {{ ?vot osr:maggioranza ?maggioranza }}
          OPTIONAL {{ ?seduta osr:dataSeduta ?data }}
          {keyset_filter}
        }}
        ORDER BY ASC(STR(?vot))
        {offset_clause}
        LIMIT {batch_limit}
        """
            rows = self.sparql_query(SENATO_SPARQL_URL, query)
            if not rows:
                break
            new_count = 0
            page_max_vot: str | None = last_vot_uri
            for row in rows:
                vot_uri = row.get("vot", "")
                if not vot_uri:
                    continue
                if page_max_vot is None or vot_uri > page_max_vot:
                    page_max_vot = vot_uri
                vote_id = f"senato:{vot_uri}"
                if vote_id in seen_ids:
                    continue
                seen_ids.add(vote_id)
                new_count += 1
                out.append(
                    {
                        "vote_id": vote_id,
                        "legislature": legislature,
                        "bill_id": None,
                        "vote_date": _normalize_iso_date(row.get("data")),
                        "label": row.get("label") or None,
                        "vote_type": row.get("tipo") or None,
                        "outcome": None,
                        "present_count": _safe_int(row.get("presenti")),
                        "voters_count": _safe_int(row.get("votanti")),
                        "favor_count": _safe_int(row.get("favorevoli")),
                        "against_count": _safe_int(row.get("contrari")),
                        "majority_threshold": _safe_int(row.get("maggioranza")),
                        "session_uri": row.get("seduta") or None,
                        "metadata": row,
                    }
                )
            if (
                limit is not None
                or len(rows) < batch_limit
                or new_count == 0
                or page_max_vot is None
                or page_max_vot == last_vot_uri
            ):
                break
            last_vot_uri = page_max_vot
        return out

    def _index_akn_paths(self) -> dict[str, list[str]]:
        # GitHub truncates the recursive repository tree before the latest legislatures.
        paths: dict[str, list[str]] = {}
        with tempfile.TemporaryDirectory() as repo:
            subprocess.run(
                ["git", "clone", "--quiet", "--bare", "--depth=1", "--filter=blob:none",
                 "--branch=master", SENATO_AKN_REPO, repo],
                check=True, timeout=300,
            )
            # Stream the million-path inventory and keep only relative AKN paths.
            with subprocess.Popen(
                ["git", "ls-tree", "-r", "--name-only", "HEAD"], cwd=repo,
                stdout=subprocess.PIPE, text=True, encoding="utf-8",
            ) as tree:
                assert tree.stdout is not None
                for line in tree.stdout:
                    path = line.rstrip("\n")
                    if path.endswith(".akn.xml"):
                        leg, act, relative = path.split("/", 2)
                        paths.setdefault(f"{leg}/{act}", []).append(relative)
                if tree.wait():
                    raise RuntimeError("Incomplete Senato Git tree")
        if not paths:
            raise RuntimeError("Empty Senato AKN inventory")
        return paths

    def list_senato_akn_files(
        self,
        legislature: int,
        id_fase: str,
        *,
        doc_types: tuple[str, ...] = DEFAULT_AKN_DOC_TYPES,
    ) -> list[dict[str, str]]:
        """Index the repository once, then look up each act by its existing cursor."""
        if self._akn_paths is None:
            self._akn_paths = self._index_akn_paths()
        atto_dir = f"Leg{legislature}/Atto{int(id_fase):08d}"
        found = []
        for relative in self._akn_paths.get(atto_dir, ()):
            doc_type, _, filename = relative.partition("/")
            if doc_type in doc_types and filename:
                found.append({
                    "legislature": str(legislature),
                    "id_fase": str(id_fase),
                    "doc_type": doc_type,
                    "filename": filename,
                    "download_url": f"{SENATO_AKN_RAW_BASE}/{atto_dir}/{relative}",
                })
        return found

    def download_bytes(self, url: str) -> bytes:
        self._pace()
        resp = self.session.get(url, timeout=self.timeout)
        resp.raise_for_status()
        return resp.content


def _safe_int(value: str | None) -> int | None:
    if value is None or not str(value).strip():
        return None
    try:
        return int(float(str(value).strip()))
    except ValueError:
        return None


def _upsert_bill(
    db: sqlite3.Connection,
    bill: dict[str, Any],
    *,
    source: str,
    known_urns: set[str],
) -> None:
    urn = bill.get("normattiva_urn")
    in_corpus = 1 if (urn and urn.casefold() in known_urns) else 0
    db.execute(
        """
        INSERT OR REPLACE INTO bills (
            bill_id, source, legislature, chamber, act_number, id_fase, id_ddl,
            title, short_title, status, nature, initiative, presentation_date,
            status_date, approved_law_number, approved_law_date, normattiva_urn,
            normattiva_in_corpus, official_url, related_urls_json, iter_json,
            dossiers_json, metadata_json, updated_at
        ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
        """,
        (
            bill["bill_id"],
            source,
            int(bill["legislature"]),
            bill.get("chamber"),
            bill.get("act_number"),
            bill.get("id_fase"),
            bill.get("id_ddl"),
            bill.get("title"),
            bill.get("short_title"),
            bill.get("status"),
            bill.get("nature"),
            bill.get("initiative"),
            bill.get("presentation_date"),
            bill.get("status_date"),
            bill.get("approved_law_number"),
            bill.get("approved_law_date"),
            urn,
            in_corpus,
            bill.get("official_url"),
            json.dumps(bill.get("related_urls", []), ensure_ascii=False),
            json.dumps(bill.get("iter", []), ensure_ascii=False),
            json.dumps(bill.get("dossiers", []), ensure_ascii=False),
            json.dumps(bill.get("metadata", {}), ensure_ascii=False),
            _utc_now(),
        ),
    )


def _upsert_vote(db: sqlite3.Connection, vote: dict[str, Any], *, source: str) -> None:
    db.execute(
        """
        INSERT OR REPLACE INTO votes (
            vote_id, source, legislature, bill_id, vote_date, label, vote_type,
            outcome, present_count, voters_count, favor_count, against_count,
            majority_threshold, session_uri, metadata_json, updated_at
        ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
        """,
        (
            vote["vote_id"],
            source,
            int(vote["legislature"]),
            vote.get("bill_id"),
            vote.get("vote_date"),
            vote.get("label"),
            vote.get("vote_type"),
            vote.get("outcome"),
            vote.get("present_count"),
            vote.get("voters_count"),
            vote.get("favor_count"),
            vote.get("against_count"),
            vote.get("majority_threshold"),
            vote.get("session_uri"),
            json.dumps(vote.get("metadata", {}), ensure_ascii=False),
            _utc_now(),
        ),
    )


def verify_archive(destination: Path) -> dict[str, Any]:
    """Verify archived AKN XML files on disk against SHA-256 hashes in archive.sqlite."""
    db_path = destination / "archive.sqlite"
    if not db_path.is_file():
        return {"checked": 0, "damaged": 0, "requeued": []}
    damaged: list[str] = []
    checked = 0
    with _init_db(db_path) as db:
        rows = db.execute(
            "SELECT doc_id, relative_path, sha256, size_bytes FROM akn_documents WHERE status='complete'"
        ).fetchall()
        for row in rows:
            checked += 1
            digest = archive_sha256(destination, row["relative_path"])
            if digest != row["sha256"]:
                damaged.append(row["doc_id"])
                db.execute(
                    "UPDATE akn_documents SET status='pending', error='checksum mismatch' WHERE doc_id=?",
                    (row["doc_id"],),
                )
        if damaged:
            db.commit()
    return {"checked": checked, "damaged": len(damaged), "requeued": damaged}


def archive(
    destination: Path,
    *,
    legislatures: tuple[int, ...] = DEFAULT_LEGISLATURES,
    sources: tuple[str, ...] = DEFAULT_SOURCES,
    akn_doc_types: tuple[str, ...] = DEFAULT_AKN_DOC_TYPES,
    max_items: int | None = None,
    resume_from_id_fase: str | int | None = None,
    reset_cursor: bool = False,
    verify: bool = False,
    normattiva_reference: Path | None = None,
    client: ParlamentoClient | None = None,
) -> dict[str, Any]:
    """Run or resume parliamentary works acquisition into ``destination/archive.sqlite``."""
    destination = Path(destination)
    destination.mkdir(parents=True, exist_ok=True)
    (destination / "SOURCE_CONDITIONS.md").write_text(
        PARLAMENTO_SOURCE_CONDITIONS, encoding="utf-8"
    )

    invalid_sources = [s for s in sources if s not in ALL_SOURCES]
    if invalid_sources:
        raise ValueError(f"unknown parlamento sources: {invalid_sources}")

    verification_report = verify_archive(destination) if verify else None
    known_urns = load_normattiva_urns(normattiva_reference)
    active_client = client or ParlamentoClient()
    owns_client = client is None
    db = _init_db(destination / "archive.sqlite")

    acquired_counts: dict[str, int] = {"bills": 0, "votes": 0, "akn_documents": 0}
    errors: list[dict[str, Any]] = []

    try:
        refresh_normattiva_membership(db, "bills", known_urns)
        if not known_urns:
            known_urns = {
                urn.casefold() for (urn,) in db.execute(
                    "SELECT DISTINCT normattiva_urn FROM bills WHERE normattiva_in_corpus=1"
                ) if urn
            }
        db.execute(
            "UPDATE sync_state SET status='partial', error='ELI-DL returned no legislative processes' "
            "WHERE source='camera-elidl' AND status='complete' AND items_count=0"
        )
        db.commit()
        for leg in legislatures:
            if "camera-elidl" in sources:
                try:
                    bills = active_client.fetch_camera_elidl_processes(leg, limit=max_items)
                    for bill in bills:
                        _upsert_bill(db, bill, source="camera-elidl", known_urns=known_urns)
                        acquired_counts["bills"] += 1
                    votes = active_client.fetch_camera_elidl_decisions(leg, limit=max_items)
                    for vote in votes:
                        _upsert_vote(db, vote, source="camera-elidl")
                        acquired_counts["votes"] += 1
                    status = "complete" if bills and max_items is None else "partial"
                    error = None if bills else "ELI-DL returned no legislative processes"
                    _upsert_sync_state(db, "camera-elidl", leg, status, len(bills), error=error)
                    db.commit()
                except Exception as exc:
                    logger.error("Camera ELI-DL leg %s failed: %s", leg, exc)
                    errors.append({"source": "camera-elidl", "legislature": leg, "error": str(exc)})
                    _upsert_sync_state(db, "camera-elidl", leg, "failed", 0, error=str(exc))
                    db.commit()

            if "senato-sparql" in sources:
                try:
                    ddls = active_client.fetch_senato_ddls(leg, limit=max_items)
                    for ddl in ddls:
                        _upsert_bill(db, ddl, source="senato-sparql", known_urns=known_urns)
                        acquired_counts["bills"] += 1
                    votes = active_client.fetch_senato_votes(leg, limit=max_items)
                    for vote in votes:
                        _upsert_vote(db, vote, source="senato-sparql")
                        acquired_counts["votes"] += 1
                    _upsert_sync_state(db, "senato-sparql", leg, "complete", len(ddls))
                    db.commit()
                except Exception as exc:
                    logger.error("Senato SPARQL leg %s failed: %s", leg, exc)
                    errors.append({"source": "senato-sparql", "legislature": leg, "error": str(exc)})
                    _upsert_sync_state(db, "senato-sparql", leg, "failed", 0, error=str(exc))
                    db.commit()

            if "senato-akn" in sources:
                try:
                    if resume_from_id_fase is not None:
                        resume_val: int | None = int(str(resume_from_id_fase))
                        resume_inclusive = True
                    elif reset_cursor:
                        resume_val = None
                        resume_inclusive = True
                    else:
                        resume_val, resume_inclusive = _load_akn_resume_cursor(db, leg)

                    if resume_val is not None:
                        op = ">=" if resume_inclusive else ">"
                        fase_rows = db.execute(
                            f"SELECT DISTINCT id_fase FROM bills "
                            f"WHERE legislature=? AND id_fase IS NOT NULL AND id_fase != '' "
                            f"AND CAST(id_fase AS INTEGER) {op} ? "
                            f"ORDER BY CAST(id_fase AS INTEGER)",
                            (leg, resume_val),
                        ).fetchall()
                    else:
                        fase_rows = db.execute(
                            "SELECT DISTINCT id_fase FROM bills "
                            "WHERE legislature=? AND id_fase IS NOT NULL AND id_fase != '' "
                            "ORDER BY CAST(id_fase AS INTEGER)",
                            (leg,),
                        ).fetchall()

                    akn_saved = 0
                    stopped_by_limit = False
                    last_completed_id_fase: str | None = None
                    current_id_fase: str | None = None
                    for row in fase_rows:
                        if max_items is not None and akn_saved >= max_items:
                            stopped_by_limit = True
                            current_id_fase = str(row["id_fase"])
                            break
                        id_fase = str(row["id_fase"])
                        current_id_fase = id_fase
                        files = active_client.list_senato_akn_files(
                            leg, id_fase, doc_types=akn_doc_types
                        )
                        act_stopped = False
                        for item in files:
                            if max_items is not None and akn_saved >= max_items:
                                act_stopped = True
                                stopped_by_limit = True
                                break
                            doc_id = f"senato-akn:{leg}:{id_fase}:{item['doc_type']}:{item['filename']}"
                            rel_path = f"akn/Leg{leg}/Atto{int(id_fase):08d}/{item['doc_type']}/{item['filename']}"
                            existing = db.execute(
                                "SELECT status, size_bytes FROM akn_documents WHERE doc_id=?",
                                (doc_id,),
                            ).fetchone()
                            if (
                                existing
                                and existing["status"] == "complete"
                                and matches_archive_size(destination / rel_path, existing["size_bytes"])
                            ):
                                continue
                            xml_bytes = active_client.download_bytes(item["download_url"])
                            frbr_uri, excerpt = _extract_akn_summary(xml_bytes)
                            out_path = destination / rel_path
                            out_path.parent.mkdir(parents=True, exist_ok=True)
                            out_path.write_bytes(xml_bytes)
                            digest = hashlib.sha256(xml_bytes).hexdigest()
                            db.execute(
                                """
                                INSERT OR REPLACE INTO akn_documents (
                                    doc_id, legislature, id_fase, doc_type, filename,
                                    relative_path, sha256, size_bytes, source_url,
                                    frbr_uri, text_excerpt, text_complete, status, error, updated_at
                                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,1,'complete',NULL,?)
                                """,
                                (
                                    doc_id,
                                    leg,
                                    id_fase,
                                    item["doc_type"],
                                    item["filename"],
                                    rel_path,
                                    digest,
                                    len(xml_bytes),
                                    item["download_url"],
                                    frbr_uri,
                                    excerpt,
                                    _utc_now(),
                                ),
                            )
                            akn_saved += 1
                            acquired_counts["akn_documents"] += 1
                            db.commit()

                        if act_stopped:
                            break
                        last_completed_id_fase = id_fase
                        _upsert_sync_state(
                            db,
                            "senato-akn",
                            leg,
                            "in_progress",
                            akn_saved,
                            cursor=json.dumps({"last_completed_id_fase": last_completed_id_fase}),
                        )
                        db.commit()

                    if stopped_by_limit and current_id_fase is not None:
                        _upsert_sync_state(
                            db,
                            "senato-akn",
                            leg,
                            "partial",
                            akn_saved,
                            cursor=json.dumps(
                                {
                                    "resume_from_id_fase": current_id_fase,
                                    "last_completed_id_fase": last_completed_id_fase,
                                }
                            ),
                        )
                    else:
                        _upsert_sync_state(
                            db,
                            "senato-akn",
                            leg,
                            "complete",
                            akn_saved,
                            cursor=json.dumps(
                                {
                                    "last_completed_id_fase": last_completed_id_fase,
                                    "exhausted": True,
                                }
                            ),
                        )
                    db.commit()
                except Exception as exc:
                    logger.error("Senato AKN leg %s failed: %s", leg, exc)
                    errors.append({"source": "senato-akn", "legislature": leg, "error": str(exc)})
                    row = db.execute(
                        "SELECT items_count, cursor FROM sync_state WHERE source='senato-akn' AND legislature=?",
                        (leg,),
                    ).fetchone()
                    _upsert_sync_state(
                        db,
                        "senato-akn",
                        leg,
                        "failed",
                        int(row["items_count"]) if row else 0,
                        error=str(exc),
                        cursor=str(row["cursor"]) if row and row["cursor"] is not None else None,
                    )
                    db.commit()

        summary: dict[str, Any] = {
            "checked_at": _utc_now(),
            "requested": {
                "legislatures": list(legislatures),
                "sources": list(sources),
                "max_items": max_items,
                "resume_from_id_fase": str(resume_from_id_fase)
                if resume_from_id_fase is not None
                else None,
                "reset_cursor": reset_cursor,
            },
            "acquired_this_run": acquired_counts,
            "verification": verification_report,
            "errors": errors,
            "sync_state": [
                dict(row)
                for row in db.execute(
                    "SELECT source, legislature, status, items_count, error, cursor FROM sync_state "
                    "ORDER BY legislature, source"
                )
            ],
            "totals": {
                "bills": db.execute("SELECT COUNT(*) FROM bills").fetchone()[0],
                "bills_with_normattiva_urn": db.execute(
                    "SELECT COUNT(*) FROM bills WHERE normattiva_urn IS NOT NULL"
                ).fetchone()[0],
                "votes": db.execute("SELECT COUNT(*) FROM votes").fetchone()[0],
                "akn_documents": db.execute(
                    "SELECT COUNT(*) FROM akn_documents WHERE status='complete'"
                ).fetchone()[0],
            },
        }
        write_json(destination / "archive-status.json", summary)
        return summary
    finally:
        if owns_client:
            active_client.session.close()
        db.close()


def iter_records(destination: Path) -> Iterator[dict[str, Any]]:
    """Yield normalized parliamentary bill & AKN records from archive.sqlite (for Parquet export)."""
    db_path = Path(destination) / "archive.sqlite"
    if not db_path.is_file():
        return
    uri = f"file:{db_path.as_posix()}?mode=ro"
    with sqlite3.connect(uri, uri=True) as db:
        db.row_factory = sqlite3.Row
        for row in db.execute("SELECT * FROM bills ORDER BY legislature, bill_id"):
            yield {
                "record_type": "bill",
                "record_id": row["bill_id"],
                "source": row["source"],
                "legislature": row["legislature"],
                "chamber": row["chamber"],
                "act_number": row["act_number"],
                "title": row["title"],
                "status": row["status"],
                "presentation_date": row["presentation_date"],
                "normattiva_urn": row["normattiva_urn"],
                "normattiva_in_corpus": bool(row["normattiva_in_corpus"]),
                "official_url": row["official_url"],
                "text": None,
                "text_complete": False,
                "format": "metadata",
            }
        for row in db.execute(
            "SELECT * FROM akn_documents WHERE status='complete' ORDER BY legislature, doc_id"
        ):
            xml_path = Path(destination) / row["relative_path"]
            xml_text = xml_path.read_text(encoding="utf-8", errors="replace") if xml_path.is_file() else None
            yield {
                "record_type": "akn_document",
                "record_id": row["doc_id"],
                "source": "senato-akn",
                "legislature": row["legislature"],
                "chamber": "S",
                "act_number": row["id_fase"],
                "title": row["filename"],
                "status": row["doc_type"],
                "presentation_date": None,
                "normattiva_urn": None,
                "normattiva_in_corpus": False,
                "official_url": row["source_url"],
                "text": xml_text or row["text_excerpt"],
                "text_complete": bool(row["text_complete"]),
                "format": "akn-xml",
            }

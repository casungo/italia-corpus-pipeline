"""Resumable archive of Italian collective bargaining (CNEL/ARAN) and local-government data (DAIT).

Verified official structured endpoints and live probe findings:
- CNEL Open Data (``cnel-ccnl``, ``cnel-aran-pa`` — IODL v2.0, weekly updates):
  Official API discovered on ``https://www.cnel.it/Archivio-Contratti/Contratti-Open-Data``:
  ``https://az-apim-cne-sa-0002-lgc-we.azure-api.net/ricerca-api/ricerca/pubblica/open-data?type=<TYPE>``
  Returns structured ``application/json`` (``{"data": [...]}``) for private-sector CCNL
  (``ARCHIVIO_CORRENTE``, ``ARCHIVIO_STORICO``, ``ACCORDI_INTERCONFEDERALI``,
  ``ACCORDI_GOVERNO_PARTI_SOCIALI``, ``CONTRATTI_QUADRO``, ``CONTRATTI_SOLIDARIETA``) and
  ARAN-CNEL public-sector national & integrative agreements
  (``ARAN_DECENTRATI_PUBBLICO_NAZIONALE``, ``ARAN_DECENTRATI_PUBBLICO``,
  ``PRE_ARAN_DECENTRATI_PUBBLICO_NAZIONALE``, ``PRE_ARAN_DECENTRATI_PUBBLICO``).
  Also supports stdlib ``.xlsx`` parsing (``zipfile`` + ``xml.etree.ElementTree``) with
  zero external dependencies. Only structured metadata + official links are stored;
  PDF contract texts are never downloaded or parsed (``text_complete=False``).
- ARAN / ``contrattintegrativipa.it``:
  ``https://www.contrattintegrativipa.it/ci/`` is an authenticated PA area ("Piattaforma
  Area riservata PA - ARAN Agenzia") without an anonymous public API; ``aranagenzia.it``
  publishes CCNL texts as PDFs. Public structured ARAN-CNEL metadata is acquired via
  ``cnel-aran-pa`` above.
- DAIT — Ministero dell'Interno:
  - ``dait-amministratori``: Official semicolon-delimited CSV Open Data at
    ``https://dait.interno.gov.it/documenti/`` (``ammreg.csv``, ``ammprov.csv``,
    ``ammmetropolitani.csv``, ``ammcom.csv``, ``maggiororgano.csv``,
    ``organistraordinariincarica.csv``).
  - ``dait-statuti``: Official Raccolta Ufficiale degli Statuti (art. 6 c. 5 TUEL) at
    ``https://dait.interno.gov.it/territorio-e-autonomie-locali/statuti``. Collects ONLY
    structured metadata + official PDF URL (``format="pdf"``, ``text_complete=False``);
    PDFs are never downloaded or parsed.
  - Municipal regulations (~7,900 Comuni) are explicitly out of scope (no central open
    repository or structured feed).
"""

from __future__ import annotations

import csv
import io
import json
import logging
import re
import sqlite3
import time
import zipfile
import xml.etree.ElementTree as ET
from collections.abc import Callable, Iterator
from datetime import datetime, timezone
from html import unescape
from html.parser import HTMLParser
from pathlib import Path
from typing import Any
from urllib.parse import urljoin

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from .dataset import write_json
from .source_conditions import SOURCE_CONDITIONS_TEXT

logger = logging.getLogger(__name__)

CNEL_OPENDATA_BASE_URL = (
    "https://az-apim-cne-sa-0002-lgc-we.azure-api.net/ricerca-api/ricerca/pubblica/open-data"
)
CNEL_PORTAL_URL = "https://www.cnel.it/Archivio-Contratti/Contratti-Open-Data"

CNEL_PRIVATE_TYPES: tuple[str, ...] = (
    "CONTRATTI_QUADRO",
    "ACCORDI_INTERCONFEDERALI",
    "ACCORDI_GOVERNO_PARTI_SOCIALI",
    "ARCHIVIO_CORRENTE",
    "ARCHIVIO_STORICO",
    "CONTRATTI_SOLIDARIETA",
)
CNEL_ARAN_PA_TYPES: tuple[str, ...] = (
    "ARAN_DECENTRATI_PUBBLICO_NAZIONALE",
    "ARAN_DECENTRATI_PUBBLICO",
    "PRE_ARAN_DECENTRATI_PUBBLICO_NAZIONALE",
    "PRE_ARAN_DECENTRATI_PUBBLICO",
)
ALL_CNEL_TYPES: tuple[str, ...] = (
    "ARCHIVIO_CORRENTE",
    "ARCHIVIO_STORICO",
    "ACCORDI_INTERCONFEDERALI",
    "ACCORDI_GOVERNO_PARTI_SOCIALI",
    "CONTRATTI_QUADRO",
    "CONTRATTI_SOLIDARIETA",
    "ARAN_DECENTRATI_PUBBLICO_NAZIONALE",
    "ARAN_DECENTRATI_PUBBLICO",
    "PRE_ARAN_DECENTRATI_PUBBLICO_NAZIONALE",
    "PRE_ARAN_DECENTRATI_PUBBLICO",
)

DAIT_AMMINISTRATORI_CSVS: dict[str, str] = {
    "ammreg": "https://dait.interno.gov.it/documenti/ammreg.csv",
    "ammprov": "https://dait.interno.gov.it/documenti/ammprov.csv",
    "ammmetropolitani": "https://dait.interno.gov.it/documenti/ammmetropolitani.csv",
    "ammcom": "https://dait.interno.gov.it/documenti/ammcom.csv",
    "maggiororgano": "https://dait.interno.gov.it/documenti/maggiororgano.csv",
    "organistraordinariincarica": (
        "https://dait.interno.gov.it/documenti/organistraordinariincarica.csv"
    ),
}
DEFAULT_DAIT_DATASETS: tuple[str, ...] = (
    "ammreg",
    "ammprov",
    "ammmetropolitani",
    "ammcom",
    "maggiororgano",
    "organistraordinariincarica",
)
DAIT_STATUTI_BASE_URL = "https://dait.interno.gov.it/territorio-e-autonomie-locali/statuti"

ALL_SOURCES = ("cnel-ccnl", "cnel-aran-pa", "dait-amministratori", "dait-statuti")
DEFAULT_SOURCES = ALL_SOURCES
DEFAULT_TIMEOUT = 45.0
DEFAULT_CNEL_TIMEOUT: tuple[float, float] = (15.0, 180.0)
DEFAULT_CNEL_MAX_RETRIES = 2
DEFAULT_REQUEST_INTERVAL = 0.25
_DAIT_STATUTI_PARTITION_RANGE_RE = re.compile(r"^pages-(\d+)\.\.(\d+)$")

_ISO_DATE_RE = re.compile(r"(\d{4}-\d{2}-\d{2})")
_DD_MM_YYYY_RE = re.compile(r"(\d{2})/(\d{2})/(\d{4})")
_XLSX_NS = "{http://schemas.openxmlformats.org/spreadsheetml/2006/main}"

LAVORO_LOCALI_SOURCE_CONDITIONS = (
    SOURCE_CONDITIONS_TEXT.rstrip()
    + "\n\n## Contrattazione collettiva (CNEL / ARAN) e fonti locali (DAIT)\n\n"
    "- CNEL — Archivio Contratti Open Data (inclusi accordi ARAN-CNEL PA): "
    "https://www.cnel.it/Archivio-Contratti/Contratti-Open-Data (licenza IODL v2.0; "
    "solo metadati strutturati e link ufficiali, nessun download/parsing PDF)\n"
    "- ARAN / contrattintegrativipa.it: il portale contrattintegrativipa.it/ci/ e' "
    "un'area riservata PA autenticata; i metadati aperti ARAN-CNEL sono acquisiti "
    "tramite CNEL Open Data (IODL v2.0).\n"
    "- Ministero dell'Interno — DAIT Anagrafe Amministratori Locali e Regionali: "
    "https://dait.interno.gov.it/elezioni/open-data/amministratori-locali-e-regionali-in-carica "
    "(Open Data CSV, attribuzione alla fonte)\n"
    "- Ministero dell'Interno — DAIT Raccolta Ufficiale degli Statuti (art. 6 c. 5 TUEL): "
    "https://dait.interno.gov.it/territorio-e-autonomie-locali/statuti "
    "(solo metadati e link PDF ufficiale, nessun download/parsing PDF)\n"
    "- Regolamenti comunali (~7.900 Comuni): fuori scope per assenza di un repertorio "
    "centrale strutturato.\n"
)


class _TextStripper(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self._parts: list[str] = []

    def handle_data(self, data: str) -> None:
        self._parts.append(data)

    def get_text(self) -> str:
        return " ".join("".join(self._parts).split())


def _strip_html(raw: str) -> str:
    parser = _TextStripper()
    parser.feed(raw)
    return parser.get_text()


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _normalize_date(value: str | None) -> str | None:
    if not value:
        return None
    raw = str(value).strip()
    if match := _ISO_DATE_RE.search(raw):
        iso = match.group(1)
    elif match := _DD_MM_YYYY_RE.search(raw):
        day, month, year = match.groups()
        iso = f"{year}-{month}-{day}"
    else:
        return None
    try:
        parsed = datetime.fromisoformat(iso).date()
    except ValueError:
        return None
    return parsed.isoformat() if parsed.year >= 1900 else None


def _build_session() -> requests.Session:
    session = requests.Session()
    retry = Retry(
        total=3,
        read=0,
        backoff_factor=0.6,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=("GET", "HEAD"),
        raise_on_status=False,
    )
    adapter = HTTPAdapter(max_retries=retry, pool_connections=8, pool_maxsize=8)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    session.headers.update({"User-Agent": "italia-corpus-lavoro-locali/1.0"})
    return session


def _ensure_sync_state_cursor_column(db: sqlite3.Connection) -> None:
    cols = {row[1] for row in db.execute("PRAGMA table_info(sync_state)")}
    if "cursor" not in cols:
        db.execute("ALTER TABLE sync_state ADD COLUMN cursor TEXT")


def _upsert_sync_state(
    db: sqlite3.Connection,
    source: str,
    partition: str,
    status: str,
    items_count: int,
    error: str | None = None,
    cursor: str | None = None,
) -> None:
    db.execute(
        """
        INSERT OR REPLACE INTO sync_state (
            source, partition, status, checked_at, items_count, error, cursor
        ) VALUES (?,?,?,?,?,?,?)
        """,
        (source, partition, status, _utc_now(), items_count, error, cursor),
    )


def _load_dait_statuti_cursor(db: sqlite3.Connection) -> tuple[int, int]:
    row = db.execute(
        "SELECT status, cursor FROM sync_state WHERE source='dait-statuti' AND partition='pages'"
    ).fetchone()
    if row and row["cursor"]:
        try:
            cursor = json.loads(row["cursor"])
            if isinstance(cursor, dict):
                if row["status"] == "complete" and cursor.get("exhausted") is True:
                    return 0, 0
                return max(0, int(cursor["next_page"])), max(0, int(cursor.get("next_item", 0)))
            if isinstance(cursor, (int, str)):
                return max(0, int(cursor)), 0
        except (KeyError, TypeError, ValueError):
            pass

    # Legacy ranges only cover a prefix if there is no gap between them.
    ranges = []
    for legacy in db.execute(
        "SELECT partition FROM sync_state WHERE source='dait-statuti' AND status='complete'"
    ):
        if match := _DAIT_STATUTI_PARTITION_RANGE_RE.fullmatch(legacy["partition"]):
            ranges.append((int(match[1]), int(match[2])))
    next_page = 0
    for start, end in sorted(ranges):
        if start > next_page:
            break
        next_page = max(next_page, end + 1)
    return next_page, 0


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
            partition TEXT NOT NULL,
            status TEXT NOT NULL,
            checked_at TEXT NOT NULL,
            items_count INTEGER NOT NULL DEFAULT 0,
            error TEXT,
            cursor TEXT,
            PRIMARY KEY (source, partition)
        );

        CREATE TABLE IF NOT EXISTS contracts (
            contract_id TEXT PRIMARY KEY,
            source TEXT NOT NULL,
            dataset_type TEXT NOT NULL,
            codice_ccnl TEXT,
            ambito TEXT,
            comparto TEXT,
            title TEXT,
            stipula_date TEXT,
            decorrenza_date TEXT,
            scadenza_date TEXT,
            pubblicazione_date TEXT,
            license TEXT NOT NULL,
            format TEXT NOT NULL,
            text_complete INTEGER NOT NULL DEFAULT 0,
            official_url TEXT,
            metadata_json TEXT,
            updated_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS local_entities (
            entity_record_id TEXT PRIMARY KEY,
            source TEXT NOT NULL,
            dataset_name TEXT NOT NULL,
            entity_type TEXT,
            entity_name TEXT,
            region_code TEXT,
            province_code TEXT,
            province_abbr TEXT,
            municipality_code TEXT,
            role TEXT,
            person_name TEXT,
            effective_date TEXT,
            official_url TEXT,
            metadata_json TEXT,
            updated_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS statutes (
            statute_id TEXT PRIMARY KEY,
            source TEXT NOT NULL,
            entity_name TEXT NOT NULL,
            entity_type TEXT,
            province TEXT,
            delibera_year INTEGER,
            format TEXT NOT NULL,
            text_complete INTEGER NOT NULL DEFAULT 0,
            official_url TEXT NOT NULL,
            pdf_url TEXT,
            metadata_json TEXT,
            updated_at TEXT NOT NULL
        );

        CREATE INDEX IF NOT EXISTS idx_contracts_source ON contracts (source, dataset_type);
        CREATE INDEX IF NOT EXISTS idx_contracts_ccnl ON contracts (codice_ccnl);
        CREATE INDEX IF NOT EXISTS idx_local_dataset ON local_entities (dataset_name, entity_name);
        CREATE INDEX IF NOT EXISTS idx_statutes_entity ON statutes (entity_name, delibera_year);
        """
    )
    _ensure_sync_state_cursor_column(db)
    for column in ("stipula_date", "decorrenza_date", "scadenza_date", "pubblicazione_date"):
        db.execute(
            f"UPDATE contracts SET {column}=NULL, updated_at=? WHERE {column} IS NOT NULL "
            f"AND ({column} < '1900-01-01' OR date({column}, '+0 days') IS NOT {column})",
            (_utc_now(),),
        )
    db.execute(
        "UPDATE statutes SET delibera_year=NULL, updated_at=? "
        "WHERE delibera_year NOT BETWEEN 1900 AND ?",
        (_utc_now(), datetime.now(timezone.utc).year),
    )
    db.commit()
    return db


class LavoroLocaliClient:
    """Thin HTTP client for CNEL/ARAN and DAIT sources (injectable for tests)."""

    def __init__(
        self,
        session: requests.Session | None = None,
        *,
        timeout: float = DEFAULT_TIMEOUT,
        cnel_timeout: float | tuple[float, float] = DEFAULT_CNEL_TIMEOUT,
        cnel_max_retries: int = DEFAULT_CNEL_MAX_RETRIES,
        request_interval: float = DEFAULT_REQUEST_INTERVAL,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        self.session = session or _build_session()
        self.timeout = timeout
        self.cnel_timeout: float | tuple[float, float] = cnel_timeout
        self.cnel_max_retries = max(0, cnel_max_retries)
        self.request_interval = request_interval
        self._sleep = sleep_fn
        self._last_request = 0.0

    def _pace(self) -> None:
        elapsed = time.monotonic() - self._last_request
        if elapsed < self.request_interval:
            self._sleep(self.request_interval - elapsed)
        self._last_request = time.monotonic()

    def fetch_bytes(
        self,
        url: str,
        *,
        params: dict[str, Any] | None = None,
        timeout: float | tuple[float, float] | None = None,
    ) -> bytes:
        is_cnel = url == CNEL_OPENDATA_BASE_URL
        effective_timeout: float | tuple[float, float] = (
            timeout if timeout is not None else (self.cnel_timeout if is_cnel else self.timeout)
        )
        max_retries = self.cnel_max_retries if is_cnel else 0
        for attempt in range(max_retries + 1):
            self._pace()
            try:
                resp = self.session.get(url, params=params, timeout=effective_timeout)
                resp.raise_for_status()
                return resp.content
            except (requests.exceptions.ReadTimeout, requests.exceptions.ConnectionError) as exc:
                if attempt >= max_retries:
                    raise
                delay = min(15.0, 2.0 * (2**attempt))
                logger.warning(
                    "Transient error fetching %s (params=%s, attempt %d/%d): %s; retrying in %.1fs",
                    url,
                    params,
                    attempt + 1,
                    max_retries,
                    exc,
                    delay,
                )
                if delay > 0:
                    self._sleep(delay)
        raise RuntimeError(f"unreachable retry loop for {url}")

    def fetch_text(self, url: str, *, params: dict[str, Any] | None = None) -> str:
        self._pace()
        resp = self.session.get(url, params=params, timeout=self.timeout)
        resp.raise_for_status()
        return resp.text

    def stream_lines(self, url: str, *, encoding: str = "cp1252") -> Iterator[str]:
        """Stream a potentially large CSV line-by-line so ``--max-items`` stops early."""
        self._pace()
        with self.session.get(url, timeout=self.timeout, stream=True) as resp:
            resp.raise_for_status()
            for raw_line in resp.iter_lines(decode_unicode=False):
                if raw_line is None:
                    continue
                try:
                    yield raw_line.decode("utf-8")
                except UnicodeDecodeError:
                    yield raw_line.decode(encoding, errors="replace")


def parse_xlsx_rows(xlsx_bytes: bytes) -> list[dict[str, str]]:
    """Parse the first worksheet of an .xlsx file using stdlib zipfile + ElementTree."""
    with zipfile.ZipFile(io.BytesIO(xlsx_bytes)) as zf:
        shared_strings: list[str] = []
        if "xl/sharedStrings.xml" in zf.namelist():
            ss_root = ET.fromstring(zf.read("xl/sharedStrings.xml"))
            for si in ss_root.findall(f"{_XLSX_NS}si"):
                parts = [t.text or "" for t in si.iter(f"{_XLSX_NS}t")]
                shared_strings.append("".join(parts))

        sheet_name = next(
            (n for n in sorted(zf.namelist()) if n.startswith("xl/worksheets/sheet") and n.endswith(".xml")),
            None,
        )
        if not sheet_name:
            return []
        sheet_root = ET.fromstring(zf.read(sheet_name))

    def _col_index(cell_ref: str) -> int:
        letters = "".join(ch for ch in cell_ref if ch.isalpha()).upper()
        idx = 0
        for ch in letters:
            idx = idx * 26 + (ord(ch) - ord("A") + 1)
        return max(0, idx - 1)

    raw_rows: list[list[str]] = []
    for row_el in sheet_root.findall(f".//{_XLSX_NS}sheetData/{_XLSX_NS}row"):
        cells: dict[int, str] = {}
        for c_el in row_el.findall(f"{_XLSX_NS}c"):
            ref = c_el.attrib.get("r", "")
            col = _col_index(ref) if ref else len(cells)
            ctype = c_el.attrib.get("t", "")
            if ctype == "inlineStr":
                val = "".join(t.text or "" for t in c_el.iter(f"{_XLSX_NS}t"))
            else:
                v_el = c_el.find(f"{_XLSX_NS}v")
                raw_v = (v_el.text or "") if v_el is not None else ""
                if ctype == "s" and raw_v.isdigit() and int(raw_v) < len(shared_strings):
                    val = shared_strings[int(raw_v)]
                else:
                    val = raw_v
            cells[col] = val.strip()
        if cells:
            width = max(cells) + 1
            raw_rows.append([cells.get(i, "") for i in range(width)])

    if len(raw_rows) < 2:
        return []
    headers = [h or f"col_{i}" for i, h in enumerate(raw_rows[0])]
    result: list[dict[str, str]] = []
    for values in raw_rows[1:]:
        padded = values + [""] * max(0, len(headers) - len(values))
        result.append(dict(zip(headers, padded[: len(headers)], strict=True)))
    return result


def parse_cnel_payload(
    raw_bytes: bytes, *, source: str, dataset_type: str
) -> list[dict[str, Any]]:
    """Parse CNEL Open Data payload (JSON ``{"data": [...]}`` or XLSX fallback)."""
    rows: list[dict[str, Any]]
    if zipfile.is_zipfile(io.BytesIO(raw_bytes)):
        rows = parse_xlsx_rows(raw_bytes)
    else:
        payload = json.loads(raw_bytes.decode("utf-8-sig"))
        if isinstance(payload, dict) and isinstance(payload.get("data"), list):
            rows = [r for r in payload["data"] if isinstance(r, dict)]
        elif isinstance(payload, list):
            rows = [r for r in payload if isinstance(r, dict)]
        else:
            rows = []

    records: list[dict[str, Any]] = []
    for idx, row in enumerate(rows):
        accordo_id = (
            row.get("identificativoAccordo")
            or row.get("idAccordoString")
            or row.get("idAccordo")
            or row.get("codiceCcnl")
            or str(idx)
        )
        codice_ccnl = row.get("codiceCcnl") or row.get("codice_ccnl") or None
        ambito = row.get("ambito") or dataset_type
        comparto = row.get("comparto") or row.get("settore") or None
        title = (
            row.get("titolo")
            or row.get("descrizione")
            or row.get("oggetto")
            or row.get("denominazione")
            or (f"{ambito} {accordo_id}".strip())
        )
        pdf_link = row.get("urlPdf") or row.get("linkPdf") or row.get("urlDocumento") or None
        official_url = str(pdf_link) if pdf_link else f"{CNEL_OPENDATA_BASE_URL}?type={dataset_type}"
        is_pdf = bool(pdf_link) or str(official_url).lower().endswith(".pdf")

        records.append(
            {
                "contract_id": f"{source}:{dataset_type}:{accordo_id}",
                "source": source,
                "dataset_type": dataset_type,
                "codice_ccnl": str(codice_ccnl).strip() if codice_ccnl else None,
                "ambito": str(ambito).strip() if ambito else None,
                "comparto": str(comparto).strip() if comparto else None,
                "title": str(title).strip() if title else None,
                "stipula_date": _normalize_date(row.get("dataStipula")),
                "decorrenza_date": _normalize_date(row.get("dataDecorrenza")),
                "scadenza_date": _normalize_date(
                    row.get("dataScadenzaContrattuale") or row.get("dataScadenzaEconomica")
                ),
                "pubblicazione_date": (
                    _normalize_date(row.get("dataPubblicazione"))
                    or _normalize_date(row.get("dataInserimento"))
                ),
                "license": "IODL v2.0",
                "format": "pdf" if is_pdf else "metadata",
                "text_complete": False,
                "official_url": official_url,
                "metadata": row,
            }
        )
    return records


def _sync_cnel(
    db: sqlite3.Connection,
    client: LavoroLocaliClient,
    *,
    source: str,
    dataset_types: tuple[str, ...],
    max_items: int | None = None,
    errors: list[dict[str, Any]] | None = None,
) -> int:
    total_saved = 0
    for dtype in dataset_types:
        if max_items is not None and total_saved >= max_items:
            break
        remaining = None if max_items is None else max_items - total_saved
        try:
            raw = client.fetch_bytes(CNEL_OPENDATA_BASE_URL, params={"type": dtype})
            records = parse_cnel_payload(raw, source=source, dataset_type=dtype)
        except Exception as exc:
            logger.error("CNEL %s (%s) failed: %s", source, dtype, exc)
            _upsert_sync_state(db, source, dtype, "failed", 0, error=str(exc))
            db.commit()
            if errors is not None:
                errors.append({"source": source, "partition": dtype, "error": str(exc)})
            continue
        selected = records[:remaining] if remaining is not None else records
        now = _utc_now()
        for rec in selected:
            db.execute(
                """
                INSERT OR REPLACE INTO contracts (
                    contract_id, source, dataset_type, codice_ccnl, ambito, comparto,
                    title, stipula_date, decorrenza_date, scadenza_date, pubblicazione_date,
                    license, format, text_complete, official_url, metadata_json, updated_at
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                """,
                (
                    rec["contract_id"],
                    rec["source"],
                    rec["dataset_type"],
                    rec["codice_ccnl"],
                    rec["ambito"],
                    rec["comparto"],
                    rec["title"],
                    rec["stipula_date"],
                    rec["decorrenza_date"],
                    rec["scadenza_date"],
                    rec["pubblicazione_date"],
                    rec["license"],
                    rec["format"],
                    0,
                    rec["official_url"],
                    json.dumps(rec["metadata"], ensure_ascii=False),
                    now,
                ),
            )
        _upsert_sync_state(db, source, dtype, "complete", len(selected))
        db.commit()
        total_saved += len(selected)
    if max_items is None and dataset_types == (
        CNEL_ARAN_PA_TYPES if source == "cnel-aran-pa" else CNEL_PRIVATE_TYPES
    ):
        partitions = db.execute(
            "SELECT partition FROM sync_state WHERE source=? AND status='complete'", (source,)
        )
        if set(dataset_types) <= {row[0] for row in partitions}:
            db.execute("DELETE FROM sync_state WHERE source=? AND partition='all'", (source,))
            db.commit()
    return total_saved


def parse_dait_csv_lines(
    lines: Iterator[str],
    *,
    dataset_name: str,
    official_url: str,
    max_items: int | None = None,
) -> list[dict[str, Any]]:
    """Parse DAIT Open Data semicolon-delimited CSV (skipping the 2-line title/date preamble)."""
    buffered: list[str] = []
    header_found = False
    for line in lines:
        stripped = line.strip()
        if not stripped:
            continue
        if not header_found:
            if ";" in stripped:
                header_found = True
                buffered.append(stripped)
            continue
        buffered.append(stripped)
        if max_items is not None and len(buffered) - 1 >= max_items:
            break

    if len(buffered) < 2:
        return []

    reader = csv.DictReader(buffered, delimiter=";")
    records: list[dict[str, Any]] = []
    for idx, row in enumerate(reader):
        if max_items is not None and len(records) >= max_items:
            break
        cleaned = {str(k).strip().lower(): (v or "").strip() for k, v in row.items() if k}
        entity_name = (
            cleaned.get("denominazione_comune")
            or cleaned.get("denominazione_provincia")
            or cleaned.get("denominazione_regione")
            or cleaned.get("denominazione_ente")
            or cleaned.get("ente")
            or ""
        )
        cognome = cleaned.get("cognome", "")
        nome = cleaned.get("nome", "")
        person = " ".join(p for p in (cognome, nome) if p) or None
        role = cleaned.get("descrizione_carica") or cleaned.get("carica") or None
        region_code = cleaned.get("codice_regione") or None
        province_code = cleaned.get("codice_provincia") or None
        municipality_code = cleaned.get("codice_comune") or None
        province_abbr = cleaned.get("sigla_provincia") or None
        eff_date = _normalize_date(
            cleaned.get("data_entrata_in_carica") or cleaned.get("data_elezione")
        )
        entity_type = (
            "comune"
            if dataset_name == "ammcom"
            else "provincia"
            if dataset_name == "ammprov"
            else "citta_metropolitana"
            if dataset_name == "ammmetropolitani"
            else "regione"
            if dataset_name == "ammreg"
            else dataset_name
        )
        key_parts = [
            dataset_name,
            region_code or "",
            province_code or "",
            municipality_code or "",
            entity_name or str(idx),
            role or "",
            person or str(idx),
        ]
        record_id = "dait-amministratori:" + "|".join(key_parts)
        records.append(
            {
                "entity_record_id": record_id,
                "source": "dait-amministratori",
                "dataset_name": dataset_name,
                "entity_type": entity_type,
                "entity_name": entity_name or None,
                "region_code": region_code,
                "province_code": province_code,
                "province_abbr": province_abbr,
                "municipality_code": municipality_code,
                "role": role,
                "person_name": person,
                "effective_date": eff_date,
                "official_url": official_url,
                "metadata": cleaned,
            }
        )
    return records


def _sync_dait_amministratori(
    db: sqlite3.Connection,
    client: LavoroLocaliClient,
    *,
    datasets: tuple[str, ...] = DEFAULT_DAIT_DATASETS,
    max_items: int | None = None,
) -> int:
    total_saved = 0
    for name in datasets:
        if max_items is not None and total_saved >= max_items:
            break
        url = DAIT_AMMINISTRATORI_CSVS.get(name)
        if not url:
            raise ValueError(f"unknown DAIT amministratori dataset: {name}")
        remaining = None if max_items is None else max_items - total_saved
        records = parse_dait_csv_lines(
            client.stream_lines(url),
            dataset_name=name,
            official_url=url,
            max_items=remaining,
        )
        now = _utc_now()
        for rec in records:
            db.execute(
                """
                INSERT OR REPLACE INTO local_entities (
                    entity_record_id, source, dataset_name, entity_type, entity_name,
                    region_code, province_code, province_abbr, municipality_code,
                    role, person_name, effective_date, official_url, metadata_json, updated_at
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                """,
                (
                    rec["entity_record_id"],
                    rec["source"],
                    rec["dataset_name"],
                    rec["entity_type"],
                    rec["entity_name"],
                    rec["region_code"],
                    rec["province_code"],
                    rec["province_abbr"],
                    rec["municipality_code"],
                    rec["role"],
                    rec["person_name"],
                    rec["effective_date"],
                    rec["official_url"],
                    json.dumps(rec["metadata"], ensure_ascii=False),
                    now,
                ),
            )
        _upsert_sync_state(db, "dait-amministratori", name, "complete", len(records))
        db.commit()
        total_saved += len(records)
    return total_saved


def parse_dait_statuti_list_html(
    html: str, *, base_url: str = DAIT_STATUTI_BASE_URL
) -> list[tuple[str, str]]:
    """Extract ``(entity_name, detail_url)`` pairs from a DAIT statuti listing page."""
    link_re = re.compile(
        r'<a[^>]+href="((?:https?://dait\.interno\.gov\.it)?/territorio-e-autonomie-locali/statuti/[^"?#]+)"[^>]*>(.*?)</a>',
        re.IGNORECASE | re.DOTALL,
    )
    items: list[tuple[str, str]] = []
    seen: set[str] = set()
    for match in link_re.finditer(html):
        url = urljoin(base_url, unescape(match.group(1)).strip())
        if url in seen:
            continue
        seen.add(url)
        label = _strip_html(match.group(2))
        items.append((label or url.rsplit("/", 1)[-1], url))
    return items


def parse_dait_statuto_detail_html(
    html: str, *, detail_url: str, fallback_name: str
) -> dict[str, Any]:
    """Extract metadata + official PDF URL from a DAIT statuto detail page (no PDF download)."""
    main_m = re.search(r"<main[^>]*>(.*?)</main>", html, re.IGNORECASE | re.DOTALL)
    body = main_m.group(1) if main_m else html
    text = _strip_html(body)

    tipo_m = re.search(
        r"Tipo\s+ente\s+territoriale:\s*([A-Za-zÀ-ÿ\s]+?)(?:\s*\(([^)]+)\))?(?:\s+Anno|\s+Statuto|$)",
        text,
        re.IGNORECASE,
    )
    entity_type = tipo_m.group(1).strip() if tipo_m else None
    province = tipo_m.group(2).strip() if tipo_m and tipo_m.group(2) else None

    year_m = re.search(r"Anno\s+delibera\s*:?\s*(\d{4})\b", text, re.IGNORECASE)
    year = int(year_m[1]) if year_m else 0
    delibera_year = year if 1900 <= year <= datetime.now(timezone.utc).year else None

    pdf_m = re.search(r'href="([^"]+\.pdf(?:\?[^"]*)?)"', body, re.IGNORECASE)
    pdf_url = urljoin(detail_url, unescape(pdf_m.group(1)).strip()) if pdf_m else None
    slug = detail_url.rstrip("/").rsplit("/", 1)[-1]

    return {
        "statute_id": f"dait-statuti:{slug}",
        "source": "dait-statuti",
        "entity_name": fallback_name,
        "entity_type": entity_type,
        "province": province,
        "delibera_year": delibera_year,
        "format": "pdf" if pdf_url else "metadata",
        "text_complete": False,
        "official_url": detail_url,
        "pdf_url": pdf_url,
        "metadata": {"slug": slug, "excerpt": text[:400]},
    }


def _sync_dait_statuti(
    db: sqlite3.Connection,
    client: LavoroLocaliClient,
    *,
    max_items: int | None = None,
    max_pages: int | None = 5,
    reset_cursor: bool = False,
) -> int:
    start_page, next_item = (0, 0) if reset_cursor else _load_dait_statuti_cursor(db)
    if reset_cursor:
        _upsert_sync_state(
            db,
            "dait-statuti",
            "pages",
            "in_progress",
            0,
            cursor=json.dumps({"next_page": 0, "last_page": None, "exhausted": False}),
        )
        db.commit()

    saved = 0
    previous_page: list[tuple[str, str]] | None = None
    exhausted = False
    last_completed_page: int | None = start_page - 1 if start_page > 0 else None
    next_page = start_page
    pages_done = 0

    while max_pages is None or max_pages <= 0 or pages_done < max_pages:
        page = start_page + pages_done
        pages_done += 1
        if max_items is not None and saved >= max_items:
            break
        html = client.fetch_text(DAIT_STATUTI_BASE_URL, params={"page": page})
        entries = parse_dait_statuti_list_html(html)
        if not entries:
            exhausted = True
            next_page = page
            break
        if previous_page == entries:
            raise ValueError(f"DAIT repeated the preceding listing at page {page}")
        previous_page = entries
        for index, (name, detail_url) in enumerate(entries[next_item:], start=next_item):
            if max_items is not None and saved >= max_items:
                next_item = index
                break
            detail_html = client.fetch_text(detail_url)
            rec = parse_dait_statuto_detail_html(
                detail_html, detail_url=detail_url, fallback_name=name
            )
            db.execute(
                """
                INSERT OR REPLACE INTO statutes (
                    statute_id, source, entity_name, entity_type, province, delibera_year,
                    format, text_complete, official_url, pdf_url, metadata_json, updated_at
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)
                """,
                (
                    rec["statute_id"],
                    rec["source"],
                    rec["entity_name"],
                    rec["entity_type"],
                    rec["province"],
                    rec["delibera_year"],
                    rec["format"],
                    0,
                    rec["official_url"],
                    rec["pdf_url"],
                    json.dumps(rec["metadata"], ensure_ascii=False),
                    _utc_now(),
                ),
            )
            saved += 1

        else:
            last_completed_page = page
            next_page = page + 1
            next_item = 0
        total_statutes = int(db.execute("SELECT COUNT(*) FROM statutes").fetchone()[0])
        _upsert_sync_state(
            db,
            "dait-statuti",
            "pages",
            "in_progress",
            total_statutes,
            cursor=json.dumps(
                {
                    "next_page": next_page,
                    "next_item": next_item,
                    "last_page": last_completed_page,
                    "exhausted": False,
                }
            ),
        )
        db.commit()
        if max_items is not None and saved >= max_items:
            break

    total_statutes = int(db.execute("SELECT COUNT(*) FROM statutes").fetchone()[0])
    final_status = "complete" if exhausted else "partial"
    _upsert_sync_state(
        db,
        "dait-statuti",
        "pages",
        final_status,
        total_statutes,
        cursor=json.dumps(
            {
                "next_page": next_page,
                "next_item": next_item,
                "last_page": last_completed_page,
                "exhausted": exhausted,
            }
        ),
    )
    if exhausted:
        db.execute("DELETE FROM sync_state WHERE source='dait-statuti' AND partition='all'")
    db.commit()
    return saved


def verify_archive(destination: Path) -> dict[str, Any]:
    """Run SQLite integrity check and summarize table counts."""
    db_path = Path(destination) / "archive.sqlite"
    if not db_path.is_file():
        return {"ok": False, "integrity_check": "missing", "counts": {}}
    uri = f"file:{db_path.as_posix()}?mode=ro"
    with sqlite3.connect(uri, uri=True) as db:
        integrity = db.execute("PRAGMA integrity_check").fetchone()[0]
        counts = {
            "contracts": db.execute("SELECT COUNT(*) FROM contracts").fetchone()[0],
            "local_entities": db.execute("SELECT COUNT(*) FROM local_entities").fetchone()[0],
            "statutes": db.execute("SELECT COUNT(*) FROM statutes").fetchone()[0],
        }
    return {"ok": integrity == "ok", "integrity_check": integrity, "counts": counts}


def archive(
    destination: Path,
    *,
    sources: tuple[str, ...] = DEFAULT_SOURCES,
    cnel_types: tuple[str, ...] | None = None,
    dait_datasets: tuple[str, ...] = DEFAULT_DAIT_DATASETS,
    statuti_max_pages: int | None = 5,
    reset_statuti_cursor: bool = False,
    cnel_timeout: float | tuple[float, float] = DEFAULT_CNEL_TIMEOUT,
    max_items: int | None = None,
    verify: bool = False,
    client: LavoroLocaliClient | None = None,
) -> dict[str, Any]:
    """Run or resume CNEL/ARAN and DAIT acquisition into ``destination/archive.sqlite``."""
    destination = Path(destination)
    destination.mkdir(parents=True, exist_ok=True)
    (destination / "SOURCE_CONDITIONS.md").write_text(
        LAVORO_LOCALI_SOURCE_CONDITIONS, encoding="utf-8"
    )

    invalid = [s for s in sources if s not in ALL_SOURCES]
    if invalid:
        raise ValueError(f"unknown lavoro-locali sources: {invalid}")
    if cnel_types is not None:
        bad_types = [t for t in cnel_types if t not in ALL_CNEL_TYPES]
        if bad_types:
            raise ValueError(f"unknown CNEL dataset types: {bad_types}")

    active_client = client or LavoroLocaliClient(cnel_timeout=cnel_timeout)
    owns_client = client is None
    db = _init_db(destination / "archive.sqlite")
    acquired: dict[str, int] = {}
    errors: list[dict[str, Any]] = []

    try:
        if "cnel-ccnl" in sources:
            types = cnel_types if cnel_types is not None else CNEL_PRIVATE_TYPES
            try:
                acquired["cnel-ccnl"] = _sync_cnel(
                    db,
                    active_client,
                    source="cnel-ccnl",
                    dataset_types=types,
                    max_items=max_items,
                    errors=errors,
                )
            except Exception as exc:
                logger.error("CNEL CCNL sync failed: %s", exc)
                errors.append({"source": "cnel-ccnl", "error": str(exc)})
                _upsert_sync_state(db, "cnel-ccnl", "all", "failed", 0, error=str(exc))
                db.commit()

        if "cnel-aran-pa" in sources:
            types = cnel_types if cnel_types is not None else CNEL_ARAN_PA_TYPES
            try:
                acquired["cnel-aran-pa"] = _sync_cnel(
                    db,
                    active_client,
                    source="cnel-aran-pa",
                    dataset_types=types,
                    max_items=max_items,
                    errors=errors,
                )
            except Exception as exc:
                logger.error("CNEL/ARAN PA sync failed: %s", exc)
                errors.append({"source": "cnel-aran-pa", "error": str(exc)})
                _upsert_sync_state(db, "cnel-aran-pa", "all", "failed", 0, error=str(exc))
                db.commit()

        if "dait-amministratori" in sources:
            try:
                acquired["dait-amministratori"] = _sync_dait_amministratori(
                    db, active_client, datasets=dait_datasets, max_items=max_items
                )
            except Exception as exc:
                logger.error("DAIT amministratori sync failed: %s", exc)
                errors.append({"source": "dait-amministratori", "error": str(exc)})
                _upsert_sync_state(db, "dait-amministratori", "all", "failed", 0, error=str(exc))
                db.commit()

        if "dait-statuti" in sources:
            try:
                acquired["dait-statuti"] = _sync_dait_statuti(
                    db,
                    active_client,
                    max_items=max_items,
                    max_pages=statuti_max_pages,
                    reset_cursor=reset_statuti_cursor,
                )
            except Exception as exc:
                logger.error("DAIT statuti sync failed: %s", exc)
                db.rollback()
                errors.append({"source": "dait-statuti", "partition": "pages", "error": str(exc)})
                row = db.execute(
                    "SELECT items_count, cursor FROM sync_state WHERE source='dait-statuti' AND partition='pages'"
                ).fetchone()
                _upsert_sync_state(
                    db,
                    "dait-statuti",
                    "pages",
                    "failed",
                    int(row["items_count"]) if row else 0,
                    error=str(exc),
                    cursor=str(row["cursor"]) if row and row["cursor"] is not None else None,
                )
                db.commit()

        sync_state = [
            dict(row)
            for row in db.execute(
                "SELECT source, partition, status, items_count, error, cursor FROM sync_state "
                "ORDER BY source, partition"
            )
        ]
        reported = {(row["source"], row.get("partition", "all")) for row in errors}
        persistent_errors = [
            {"source": row["source"], "partition": row["partition"], "error": row["error"]}
            for row in sync_state
            if row["status"] == "failed" and (row["source"], row["partition"]) not in reported
        ]
        verification = verify_archive(destination) if verify else None
        summary: dict[str, Any] = {
            "checked_at": _utc_now(),
            "requested": {
                "sources": list(sources),
                "cnel_types": list(cnel_types) if cnel_types is not None else None,
                "dait_datasets": list(dait_datasets),
                "statuti_max_pages": statuti_max_pages,
                "reset_statuti_cursor": reset_statuti_cursor,
                "max_items": max_items,
            },
            "acquired_this_run": acquired,
            "verification": verification,
            "errors": errors + persistent_errors,
            "errors_this_run": errors,
            "sync_state": sync_state,
            "totals": {
                "contracts": db.execute("SELECT COUNT(*) FROM contracts").fetchone()[0],
                "local_entities": db.execute("SELECT COUNT(*) FROM local_entities").fetchone()[0],
                "statutes": db.execute("SELECT COUNT(*) FROM statutes").fetchone()[0],
            },
        }
        write_json(destination / "archive-status.json", summary)
        return summary
    finally:
        if owns_client:
            active_client.session.close()
        db.close()


def iter_records(destination: Path) -> Iterator[dict[str, Any]]:
    """Yield normalized CNEL/ARAN contract, DAIT entity, and statute records."""
    db_path = Path(destination) / "archive.sqlite"
    if not db_path.is_file():
        return
    uri = f"file:{db_path.as_posix()}?mode=ro"
    with sqlite3.connect(uri, uri=True) as db:
        db.row_factory = sqlite3.Row
        for row in db.execute("SELECT * FROM contracts ORDER BY source, dataset_type, contract_id"):
            yield {
                "record_type": "contract",
                "record_id": row["contract_id"],
                "source": row["source"],
                "dataset_type": row["dataset_type"],
                "codice_ccnl": row["codice_ccnl"],
                "ambito": row["ambito"],
                "comparto": row["comparto"],
                "title": row["title"],
                "stipula_date": row["stipula_date"],
                "decorrenza_date": row["decorrenza_date"],
                "scadenza_date": row["scadenza_date"],
                "pubblicazione_date": row["pubblicazione_date"],
                "license": row["license"],
                "format": row["format"],
                "text_complete": bool(row["text_complete"]),
                "official_url": row["official_url"],
            }
        for row in db.execute(
            "SELECT * FROM local_entities ORDER BY dataset_name, entity_name, entity_record_id"
        ):
            yield {
                "record_type": "local_entity",
                "record_id": row["entity_record_id"],
                "source": row["source"],
                "dataset_name": row["dataset_name"],
                "entity_type": row["entity_type"],
                "entity_name": row["entity_name"],
                "region_code": row["region_code"],
                "province_code": row["province_code"],
                "province_abbr": row["province_abbr"],
                "municipality_code": row["municipality_code"],
                "role": row["role"],
                "person_name": row["person_name"],
                "effective_date": row["effective_date"],
                "official_url": row["official_url"],
            }
        for row in db.execute("SELECT * FROM statutes ORDER BY entity_name, statute_id"):
            yield {
                "record_type": "statute",
                "record_id": row["statute_id"],
                "source": row["source"],
                "entity_name": row["entity_name"],
                "entity_type": row["entity_type"],
                "province": row["province"],
                "delibera_year": row["delibera_year"],
                "format": row["format"],
                "text_complete": bool(row["text_complete"]),
                "official_url": row["official_url"],
                "pdf_url": row["pdf_url"],
            }

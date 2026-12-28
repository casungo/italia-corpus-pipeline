from collections import defaultdict
from contextlib import nullcontext
from datetime import date
import re
import time

import requests

from .config import (
    BASE_URL, COLLECTIONS_URL, DOWNLOAD_MAX_ATTEMPTS, DOWNLOAD_RETRY_SLEEP_SEC,
    DOWNLOAD_TIMEOUT, logger,
)
from .converter import SnapshotDeadlineReached

OPENDATA_SEARCH_URL = f"{BASE_URL}/ricerca/avanzata"
_OPENDATA_HEADERS = {
    "Origin": "https://dati.normattiva.it",
    "Accept": "application/json",
    "Content-Type": "application/json",
}
_OPENDATA_PAGE_SIZE = 5000
_RETRYABLE_STATUS = frozenset({429, 500, 502, 503, 504})
_ISO_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def fetch_predefined_collections() -> list[dict]:
    """GET /collections/collection-predefinite."""
    response = requests.get(COLLECTIONS_URL, timeout=DOWNLOAD_TIMEOUT)
    response.raise_for_status()
    data = response.json()
    if not isinstance(data, list):
        raise TypeError("L'endpoint delle collezioni deve restituire un array JSON")
    logger.info("Fetched %d predefined collections from Normattiva", len(data))
    return data


def pick_formato_richiesta(codes: set[str]) -> str:
    """V se disponibile; altrimenti O; altrimenti M; altrimenti V come fallback."""
    if "V" in codes:
        return "V"
    if "O" in codes:
        return "O"
    if "M" in codes:
        return "M"
    return "V"


def merge_collections_by_name(rows: list[dict]) -> list[dict]:
    """Una sola riga per nomeCollezione, con formatoRichiesta scelto (V > O > M)."""
    by_name: dict[str, list[dict]] = defaultdict(list)
    for row in rows:
        nome = (row.get("nomeCollezione") or row.get("nome") or "").strip()
        if nome:
            by_name[nome].append(row)

    order: list[str] = []
    seen: set[str] = set()
    for row in rows:
        nome = (row.get("nomeCollezione") or row.get("nome") or "").strip()
        if nome and nome not in seen:
            seen.add(nome)
            order.append(nome)

    out: list[dict] = []
    for nome in order:
        group = by_name[nome]
        codes = {(r.get("formatoCollezione") or "").strip().upper() for r in group} & {
            "O",
            "M",
            "V",
        }
        chosen = pick_formato_richiesta(codes)
        pick = next(
            (
                r
                for r in group
                if (r.get("formatoCollezione") or "").strip().upper() == chosen
            ),
            group[0],
        )
        merged = dict(pick)
        merged["nomeCollezione"] = nome
        merged["formatoCollezione"] = chosen
        merged["formatiDisponibili"] = sorted(codes)
        out.append(merged)
    return out


def collection_download_params(collection: dict) -> dict:
    """Build query parameters for the collection download endpoint."""
    fr = (
        collection.get("formatoCollezione") or collection.get("formatoRichiesta") or "V"
    )
    fr = str(fr).strip().upper()
    if fr not in ("O", "M", "V"):
        fr = "V"
    return {
        "nome": (
            collection.get("nomeCollezione") or collection.get("nome") or ""
        ).strip(),
        "formato": "AKN",
        "formatoRichiesta": fr,
    }


def _check_catalog_deadline(deadline_monotonic: float | None) -> None:
    if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
        raise SnapshotDeadlineReached("opendata_catalog")


def _post_opendata_page(
    session: requests.Session,
    year: int,
    page: int,
    deadline_monotonic: float | None,
) -> dict:
    body = {
        "annoProvvedimento": str(year),
        "paginazione": {
            "paginaCorrente": page,
            "numeroElementiPerPagina": _OPENDATA_PAGE_SIZE,
        },
    }
    last_error: Exception | None = None
    for attempt in range(1, DOWNLOAD_MAX_ATTEMPTS + 1):
        _check_catalog_deadline(deadline_monotonic)
        try:
            response = session.post(
                OPENDATA_SEARCH_URL,
                json=body,
                headers=_OPENDATA_HEADERS,
                timeout=DOWNLOAD_TIMEOUT,
            )
            response.raise_for_status()
            payload = response.json()
            if not isinstance(payload, dict):
                raise ValueError(f"OpenData search returned {type(payload).__name__}, expected object")
            return payload
        except requests.HTTPError as exc:
            resp = exc.response
            if resp is None or resp.status_code not in _RETRYABLE_STATUS:
                raise
            last_error = exc
        except (requests.RequestException, ValueError) as exc:
            last_error = exc
        if attempt < DOWNLOAD_MAX_ATTEMPTS:
            delay = DOWNLOAD_RETRY_SLEEP_SEC * attempt
            if deadline_monotonic is not None and time.monotonic() + delay >= deadline_monotonic:
                raise SnapshotDeadlineReached("opendata_catalog")
            time.sleep(delay)
    raise RuntimeError(
        f"OpenData catalog query failed for year={year} page={page} "
        f"after {DOWNLOAD_MAX_ATTEMPTS} attempts: {last_error}"
    )


def fetch_opendata_catalog(
    since_year: int = 1861,
    until_year: int | None = None,
    *,
    session: requests.Session | None = None,
    deadline_monotonic: float | None = None,
) -> list[dict]:
    """Query /ricerca/avanzata year-by-year and return deduplicated normalized act entries."""
    end_year = date.today().year if until_year is None else until_year
    seen: dict[tuple[str, str], dict] = {}
    with nullcontext(session) if session is not None else requests.Session() as client:
        for year in range(end_year, since_year - 1, -1):
            page = 1
            fetched = 0
            while True:
                payload = _post_opendata_page(client, year, page, deadline_monotonic)
                total = int(payload.get("numeroAttiTrovati") or 0)
                rows = payload.get("listaAtti") or []
                if not isinstance(rows, list):
                    raise ValueError(f"listaAtti for year={year} page={page} is not a list")
                for row in rows:
                    if not isinstance(row, dict):
                        continue
                    code = str(row.get("codiceRedazionale") or "").strip()
                    pub = str(row.get("dataGU") or "").strip()[:10]
                    if not code or not _ISO_DATE.match(pub):
                        continue
                    key = (code, pub)
                    if key in seen:
                        continue
                    last_mod = row.get("dataUltimaModifica")
                    seen[key] = {
                        "code": code,
                        "publication_date": pub,
                        "type": str(row.get("denominazioneAtto") or "").strip(),
                        "year": year,
                        "last_modified": str(last_mod).strip() if last_mod else None,
                    }
                fetched += len(rows)
                if not rows or fetched >= total:
                    break
                page += 1
    logger.info(
        "Fetched OpenData catalog: %d unique acts (%d-%d)",
        len(seen), since_year, end_year,
    )
    return list(seen.values())

"""Incremental, append-only Normattiva history. Only verified refs are exposed."""

from __future__ import annotations

import fcntl
import gzip
import hashlib
import json
import re
import shutil
import sqlite3
import threading
import time
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from contextlib import closing
from datetime import date, datetime
from itertools import batched, combinations
from os.path import commonprefix
from pathlib import Path
from zipfile import BadZipFile, ZipFile

import requests

from .config import WORKER_PROCESSES, logger
from .converter import SnapshotDeadlineReached, worker_mp_context
from .git_ops import git
from .history import (
    START,
    ActKey,
    Stems,
    _direct_exporter,
    _history_body,
    _identities,
    _index_members,
    _members,
    _rendition,
    _schema,
    _stems,
    _timeline,
    _write_commits,
    compress_markdown_blob,
    event_time,
    read_version_blob,
    read_version_markdown,
)
from .history_review import (
    CATALOG_EXCEPTIONS,
    DIRECT_OVERLAPS,
    OVERLAP_EXCEPTIONS,
    REVIEWED_RENDITIONS,
    OverlapSource,
    overlap_digest,
    wording_sha256,
)
from .law_history import ROME, _body, _plain, same_wording
from .normattiva import collection_download_params, fetch_predefined_collections
from .normattiva_pipeline import _collection_fingerprint, _download
from .snapshot import QualityGateError, sha256_file

REF = "refs/heads/history"
CANDIDATE = "refs/italia-corpus/candidate"
PLAN_VERSION = 4
_REPACK_FULL_THRESHOLD = 20
_HEADING_ANCHOR = re.compile(r'^<a id="([^"]+)"[^\n]*></a>$', re.M)
_PROMULGATING_AUTHORITY = re.compile(r"\s*(?:IL|LA) (?:PRESIDENTE|MINISTR[OA])\b", re.I)
_ENACTING_FORMULA = re.compile(
    r"\b(?:adotta|a d o t t a|decreta|emana|promulga)[^.!?:;\n]*:\s*$", re.I
)

type HistoryEvent = tuple[str, str, str, int, str, str, str]
type OverlapCandidate = tuple[str, str, HistoryEvent]  # collection, formats, event


def _save(path: Path, value: dict) -> None:
    temporary = path.with_suffix(".partial")
    temporary.write_text(json.dumps(value, sort_keys=True, ensure_ascii=False) + "\n")
    temporary.replace(path)


def _key(name: str) -> str:
    return "Codici" if name == "Codici" else hashlib.sha256(name.encode()).hexdigest()


def _probe_omitted_verified_archives(
    root: Path,
    selected: set[str],
    inventory: dict,
    names: dict[str, str],
    session: requests.Session,
    *,
    deadline_monotonic: float | None = None,
) -> None:
    """Probe previously verified archives omitted from the live catalog listing."""
    saved = root / "report.json"
    if not saved.exists():
        return
    try:
        previous = json.loads(saved.read_text())
    except (OSError, ValueError):
        return
    if not isinstance(previous, dict):
        return
    prev_sources = previous.get("sources")
    prev_collections = previous.get("collections")
    prev_fingerprints = previous.get("fingerprints") or {}
    if not isinstance(prev_sources, dict) or not isinstance(prev_collections, dict):
        return
    prev_names = {_key(cname): cname for cname in prev_collections}
    for archive in sorted(prev_sources.keys() - inventory.keys()):
        if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
            raise SnapshotDeadlineReached("history_discover")
        key, sep, kind = archive.rpartition("-")
        cname = prev_names.get(key)
        if not sep or not cname or kind not in {"O", "M", "V"}:
            continue
        if selected and cname not in selected:
            continue
        sibling_counts = [
            int(fp.get("numero_atti") or 0)
            for sibling_kind in ("M", "O", "V")
            if (fp := inventory.get(f"{key}-{sibling_kind}"))
        ]
        prev_count = int((prev_fingerprints.get(archive) or {}).get("numero_atti") or 0)
        numero_atti = max(sibling_counts) if sibling_counts else prev_count
        synthetic = {
            "nomeCollezione": cname,
            "formatoCollezione": kind,
            "numeroAtti": numero_atti,
        }
        try:
            fingerprint = _collection_fingerprint(synthetic, session)
        except requests.RequestException as exc:
            logger.warning(
                "Normattiva catalog omitted %s-%s and direct probe failed (%s)",
                cname,
                kind,
                type(exc).__name__,
            )
            continue
        if not (fingerprint.get("etag") and fingerprint.get("length")):
            logger.warning(
                "Normattiva catalog omitted %s-%s and direct probe returned no reliable fingerprint",
                cname,
                kind,
            )
            continue
        logger.warning(
            "Normattiva catalog omitted previously verified %s-%s; direct probe succeeded "
            "(length=%d, etag=%s)",
            cname,
            kind,
            fingerprint["length"],
            fingerprint["etag"],
        )
        names[cname] = key
        inventory[archive] = fingerprint


def _discover(
    root: Path,
    selected: set[str],
    *,
    deadline_monotonic: float | None = None,
) -> tuple[dict, dict]:
    """One fingerprint per format. A creation date alone never invalidates an archive."""
    inventory: dict = {}
    names: dict[str, str] = {}
    probe_tasks: list[tuple[str, str, str, dict]] = []
    for row in fetch_predefined_collections():
        if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
            raise SnapshotDeadlineReached("history_discover")
        name = collection_download_params(row)["nome"]
        kind = str(row.get("formatoCollezione") or "").strip().upper()
        if not name or kind not in {"O", "M", "V"} or (selected and name not in selected):
            continue
        key = _key(name)
        names[name] = key
        probe_tasks.append((name, kind, f"{key}-{kind}", row))

    if len(probe_tasks) > 1:
        local = threading.local()
        created: list[requests.Session] = []
        lock = threading.Lock()

        def probe_one(task: tuple[str, str, str, dict]) -> tuple[str, str, str, dict]:
            if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
                raise SnapshotDeadlineReached("history_discover")
            client = getattr(local, "session", None)
            if client is None:
                client = requests.Session()
                local.session = client
                with lock:
                    created.append(client)
            t_name, t_kind, t_archive, t_row = task
            return t_name, t_kind, t_archive, _collection_fingerprint(t_row, client)

        try:
            with ThreadPoolExecutor(max_workers=min(6, len(probe_tasks))) as pool:
                probed = list(pool.map(probe_one, probe_tasks))
        finally:
            for client in created:
                client.close()
        for t_name, t_kind, t_archive, fingerprint in probed:
            if t_archive in inventory and inventory[t_archive] != fingerprint:
                raise QualityGateError(f"Conflicting catalog entries for {t_name}-{t_kind}")
            inventory[t_archive] = fingerprint
        with requests.Session() as session:
            _probe_omitted_verified_archives(
                root, selected, inventory, names, session, deadline_monotonic=deadline_monotonic
            )
    else:
        with requests.Session() as session:
            for t_name, t_kind, t_archive, t_row in probe_tasks:
                if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
                    raise SnapshotDeadlineReached("history_discover")
                fingerprint = _collection_fingerprint(t_row, session)
                if t_archive in inventory and inventory[t_archive] != fingerprint:
                    raise QualityGateError(f"Conflicting catalog entries for {t_name}-{t_kind}")
                inventory[t_archive] = fingerprint
            _probe_omitted_verified_archives(
                root, selected, inventory, names, session, deadline_monotonic=deadline_monotonic
            )
    if not inventory or selected - names.keys():
        raise QualityGateError(f"Missing Normattiva collections: {sorted(selected - names.keys())}")
    by_key = {key: name for name, key in names.items()}
    paths: dict = {}
    pending: list[tuple[str, str, dict, Path, dict, bool]] = []
    for archive, fingerprint in sorted(inventory.items()):
        if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
            raise SnapshotDeadlineReached("history_download")
        name = by_key[archive[:-2]]
        reliable = bool(fingerprint["etag"] and fingerprint["length"])
        token = hashlib.sha256(json.dumps(fingerprint, sort_keys=True).encode()).hexdigest()
        directory = root / "archives" / token
        path = directory / f"{archive}.zip"
        params = {"nome": name, "formato": "AKN", "formatoRichiesta": archive[-1]}
        if not reliable:
            # Never reuse a previous transfer on the strength of the edition date.
            path.unlink(missing_ok=True)
        if not path.exists() or path.stat().st_size != fingerprint["length"]:
            pending.append((name, archive, params, path, fingerprint, reliable))
        paths.setdefault(name, {})[archive[-1]] = path

    def fetch_one(task: tuple[str, str, dict, Path, dict, bool]) -> None:
        name, _archive, params, path, fingerprint, reliable = task
        if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
            raise SnapshotDeadlineReached("history_download")
        if deadline_monotonic is not None:
            _download(params, path, path, deadline_monotonic=deadline_monotonic)
        else:
            _download(params, path, path)
        if reliable and path.stat().st_size != fingerprint["length"]:
            raise QualityGateError(f"Archive length changed during download: {name}")

    if len(pending) > 1:
        with ThreadPoolExecutor(max_workers=min(4, len(pending))) as pool:
            futures = [pool.submit(fetch_one, task) for task in pending]
            try:
                for future in futures:
                    future.result()
            except BaseException:
                for future in futures:
                    future.cancel()
                raise
    elif len(pending) == 1:
        fetch_one(pending[0])
    return paths, inventory


def _index(
    db: sqlite3.Connection,
    archives: dict[str, dict[str, Path]],
    fingerprints: dict,
    workers: int,
    *,
    recovery_dir: Path | None = None,
    deadline_monotonic: float | None = None,
) -> dict[str, str]:
    _schema(db)
    db.execute("CREATE INDEX IF NOT EXISTS versions_inventory ON versions(archive,urn,code,publication)")
    db.execute("CREATE INDEX IF NOT EXISTS versions_identity ON versions(urn,code,publication)")
    db.execute("CREATE INDEX IF NOT EXISTS versions_day ON versions(archive,day)")
    db.execute("CREATE INDEX IF NOT EXISTS dates_entry ON dates(archive,entry)")
    db.execute("CREATE TABLE IF NOT EXISTS plans (name TEXT PRIMARY KEY, plan TEXT)")
    db.execute("CREATE TABLE IF NOT EXISTS indexed (archive TEXT PRIMARY KEY, token TEXT)")
    db.execute(
        "CREATE TABLE IF NOT EXISTS archive_members ("
        "archive TEXT NOT NULL, member TEXT NOT NULL, crc INTEGER NOT NULL, size INTEGER NOT NULL, "
        "PRIMARY KEY (archive, member))"
    )
    known = dict(db.execute("SELECT * FROM sources"))
    complete = dict(db.execute("SELECT * FROM indexed"))
    sources = {}
    with ProcessPoolExecutor(workers, mp_context=worker_mp_context()) as pool:
        for name, paths in archives.items():
            identities = None
            codici_v_changed = False
            if name == "Codici" and "V" in paths:
                v_archive = f"{_key(name)}-V"
                v_probe = fingerprints.get(v_archive, {})
                v_token = json.dumps(v_probe, sort_keys=True)
                if not (
                    v_probe.get("etag")
                    and v_probe.get("length")
                    and complete.get(v_archive) == v_token
                    and v_archive in known
                ):
                    codici_v_changed = known.get(v_archive) != sha256_file(paths["V"])
            for kind, path in paths.items():
                if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
                    raise SnapshotDeadlineReached("history_index")
                archive = f"{_key(name)}-{kind}"
                if path.stem != archive:
                    raise QualityGateError(f"Invalid archive key: {path}")
                probe = fingerprints.get(archive, {})
                token = json.dumps(probe, sort_keys=True)
                if (
                    probe.get("etag")
                    and probe.get("length")
                    and complete.get(archive) == token
                    and archive in known
                ):
                    sources[archive] = known[archive]
                    continue
                digest = sources[archive] = sha256_file(path)
                archive_changed = known.get(archive) != digest
                new_member_meta: dict[str, tuple[int, int]] | None = None
                if archive_changed:
                    db.execute("DELETE FROM plans WHERE name=?", (name,))
                    db.execute("DELETE FROM indexed WHERE archive=?", (archive,))
                    old_meta = {
                        row[0]: (row[1], row[2])
                        for row in db.execute(
                            "SELECT member, crc, size FROM archive_members WHERE archive=?",
                            (archive,),
                        )
                    }
                    indexed_members = {
                        row[0]
                        for row in db.execute(
                            "SELECT member FROM versions WHERE archive=?", (archive,)
                        )
                    }
                    from .snapshot import safe_zip_members

                    with ZipFile(path) as zf:
                        new_member_meta = {
                            info.filename: (info.CRC, info.file_size)
                            for info in safe_zip_members(zf)
                        }
                    can_diff = (
                        bool(old_meta)
                        and old_meta.keys() == indexed_members
                        and not (name == "Codici" and codici_v_changed)
                    )
                    if can_diff:
                        removed = old_meta.keys() - new_member_meta.keys()
                        changed = {
                            member
                            for member, sig in new_member_meta.items()
                            if old_meta.get(member) != sig
                        }
                        stale = removed | changed
                        if stale:
                            stale_rows = [(archive, member) for member in stale]
                            for table in ("versions", "dates", "archive_members"):
                                db.executemany(
                                    f"DELETE FROM {table} WHERE archive=? AND member=?",
                                    stale_rows,
                                )
                            logger.info(
                                "%s: incremental ZIP diff (%d unchanged, %d changed, %d removed)",
                                archive,
                                len(new_member_meta) - len(changed),
                                len(changed),
                                len(removed),
                            )
                    else:
                        for table in ("versions", "dates", "archive_members"):
                            db.execute(f"DELETE FROM {table} WHERE archive=?", (archive,))
                    db.execute("INSERT OR REPLACE INTO sources VALUES (?,?)", (archive, digest))
                    db.commit()
                if archive_changed or archive not in complete:
                    if name == "Codici" and "V" in paths and identities is None:
                        identities = _identities(paths["V"])
                    _index_members(
                        db, pool, path, identities,
                        multiversion=paths.get("M") if kind in {"O", "V"} else None,
                        recovery_dir=recovery_dir,
                        deadline_monotonic=deadline_monotonic,
                    )
                    if new_member_meta is None:
                        from .snapshot import safe_zip_members

                        with ZipFile(path) as zf:
                            new_member_meta = {
                                info.filename: (info.CRC, info.file_size)
                                for info in safe_zip_members(zf)
                            }
                    db.executemany(
                        "INSERT OR REPLACE INTO archive_members VALUES (?,?,?,?)",
                        ((archive, m, crc, sz) for m, (crc, sz) in new_member_meta.items()),
                    )
                db.execute("INSERT OR REPLACE INTO indexed VALUES (?,?)", (archive, token))
                db.commit()
    return sources


def _text(db: sqlite3.Connection, rowid: int) -> str:
    return _body(read_version_markdown(db, rowid).decode())


def _matches_initial_multiversion(
    db: sqlite3.Connection, collection: str, identity: ActKey, facsimile: int, alternate: int,
) -> bool:
    return db.execute(
        """SELECT 1 FROM versions
           WHERE archive=? AND urn=? AND code=? AND publication=? AND event='pubblicazione'
           AND (source_sha256,body_sha256) = (
               SELECT source_sha256,body_sha256 FROM versions WHERE rowid=?
           )
           AND (SELECT archive FROM versions WHERE rowid=?) = ?""",
        (collection + "-M", *identity, alternate, facsimile, collection + "-O"),
    ).fetchone() is not None


def _missing_preamble(complete: str, original_only: str) -> bool:
    """Recognize the Abrogati export that starts at the first heading."""
    first = _HEADING_ANCHOR.search(complete)
    other = _HEADING_ANCHOR.search(original_only)
    if not first or not other or original_only[:other.start()].strip():
        return False
    preamble = complete[:first.start()]
    return bool(
        len(preamble) <= 12000
        and len(preamble.splitlines()) <= 64
        and _PROMULGATING_AUTHORITY.match(preamble)
        and _ENACTING_FORMULA.search(preamble)
        and first[1] == other[1]
        and _rendition(_body("---\n\n---\n" + complete[first.end():]))
        == _rendition(_body("---\n\n---\n" + original_only[other.end():]))
    )


def _confirmed_passage(left: str, right: str, export: str) -> int | None:
    """Bound the entire difference by two unique, ordered runs of shared text."""
    start = len(commonprefix((left, right)))
    end = len(commonprefix((left[::-1], right[::-1])))
    if min(start, end) < 30 or start + end > min(len(left), len(right)):
        return None
    before, after = left[start - 30:start], left[-end:][:30]
    for text in (left, right, export):
        if any(text.find(marker) != text.rfind(marker) or marker not in text
               for marker in (before, after)):
            return None
    for i, text in enumerate((left, right)):
        if before + text[start:-end] + after in export:
            return i
    return None


def _confirmed_sections(first: str, second: str, direct: str) -> int | None:
    """Require one source to agree with the export at every disputed anchor."""
    parts = [_HEADING_ANCHOR.split(text) for text in (first, second, direct)]
    anchors = parts[0][1::2]
    # Direct exports may spell unrelated anchors differently (e.g. art. 2409).
    # Both archives must have identical order. Each disputed section must be
    # unique and at the same position in all three texts.
    exported = parts[2][1::2]
    if not anchors or anchors != parts[1][1::2] or len(exported) != len(anchors):
        return None
    selected = None
    for i, (a, b, export) in enumerate(zip(*(p[::2] for p in parts), strict=True)):
        if a == b:
            continue
        left, right, evidence = (_rendition(_body("---\n---\n" + s)) for s in (a, b, export))
        if left == right:
            continue
        if i:
            anchor = anchors[i - 1]
            if exported[i - 1] != anchor or anchors.count(anchor) != 1 or exported.count(anchor) != 1:
                return None
        match: int | None
        if evidence == left:
            match = 0
        elif evidence == right:
            match = 1
        else:
            match = _confirmed_passage(left, right, evidence)
            if match is None:
                return None
        if selected is not None and selected != match:
            return None
        selected = match
    return selected


def _direct_overlap(
    db: sqlite3.Connection,
    directory: Path,
    download: bool,
    identity: ActKey,
    day: str,
    code: str,
    rows: tuple[int, int],
    sources: dict[int, OverlapSource],
) -> tuple[int, str]:
    directory.mkdir(parents=True, exist_ok=True)
    (member,) = db.execute("SELECT member FROM versions WHERE rowid=?", (rows[0],)).fetchone()
    load = _direct_exporter(directory, download, "overlaps", identity, {}, "overlaps", code, member)
    body, digest = load(day)
    exact = [row for row in rows if sources[row][1] == digest]
    if len(exact) == 1:
        return exact[0], digest
    first, second = (_history_body(read_version_blob(db, row)) for row in rows)
    rendered = _rendition(_body("---\n---\n" + body))
    matches = [
        row for row, text in zip(rows, (first, second), strict=True)
        if _rendition(_body("---\n---\n" + text)) == rendered
    ]
    if len(matches) == 1:
        return matches[0], digest
    choice = _confirmed_sections(first, second, body)
    if choice is None:
        raise QualityGateError(f"Conflicting collections for {identity[0]} on {day}")
    return rows[choice], digest


def _arbitration_digest(pairs: list[tuple[str, str]]) -> str:
    payload = json.dumps(sorted(pairs), separators=(",", ":"))
    return hashlib.sha256(payload.encode()).hexdigest()


def _resolve_overlap(
    db: sqlite3.Connection,
    identity: ActKey,
    day: str,
    candidates: list[OverlapCandidate],
    reconciled_originals: dict[int, str],
    today: date,
    direct: Path,
    download: bool,
    previous: list[dict],
    arbitrations: dict[str, list[tuple[str, str]]],
) -> tuple[HistoryEvent, list[dict]]:
    stamps = {item[0] for _, _, item in candidates if len(item[0]) > 10}
    if len(stamps) > 1:
        raise QualityGateError(f"Conflicting source timestamps for {identity[0]} on {day}")
    resolved_day = next(iter(stamps), day)
    rejected: set[int] = set()
    decisions: list[dict] = []
    bodies: dict[int, str] = {}
    renditions: dict[int, str] = {}
    plains: dict[int, str] = {}
    sources: dict[int, OverlapSource] = {}
    for (a, a_formats, left), (b, b_formats, right) in combinations(candidates, 2):
        x, y = left[3], right[3]
        if x == y:
            continue
        for rowid in (x, y):
            if rowid not in bodies:
                bodies[rowid] = _text(db, rowid)
        if bodies[x] == bodies[y]:
            continue
        for rowid in (x, y):
            if rowid not in sources:
                sources[rowid] = db.execute(
                    "SELECT archive,source_sha256,body_sha256 FROM versions WHERE rowid=?",
                    (rowid,),
                ).fetchone()
        a_archive, b_archive = sources[x][0], sources[y][0]
        selection = None
        reason = None
        review = None
        pinned_review = None
        if a != b and left[2] == right[2] == "pubblicazione":
            if (prior := reconciled_originals.get(x)) and _matches_initial_multiversion(
                db, prior, identity, x, y
            ):
                selection, reason = x, "originale_riconciliato"
            elif (prior := reconciled_originals.get(y)) and _matches_initial_multiversion(
                db, prior, identity, y, x
            ):
                selection, reason = y, "originale_riconciliato"
            else:
                for complete, incomplete, name, complete_formats, incomplete_formats in (
                    (x, y, b, a_formats, b_formats), (y, x, a, b_formats, a_formats),
                ):
                    if (
                        name != "Atti normativi abrogati (in originale)"
                        or "M" not in complete_formats
                        or incomplete_formats != "O"
                        or not sources[incomplete][0].endswith("-O")
                    ):
                        continue
                    full, short = (
                        _history_body(read_version_blob(db, rowid))
                        for rowid in (complete, incomplete)
                    )
                    if _missing_preamble(full, short):
                        selection, reason = complete, "preambolo"
                        break
        cached = None
        if a != b and identity[1] in DIRECT_OVERLAPS:
            # The prior report is an untrusted cache of direct AKN arbitrations.
            # Rebuild the directional pin from SQLite and verify the entire act
            # before returning a plan. Never treat a prior eccezione_revisionata
            # as a cached export_akn: if a reviewed exception is retired in
            # favor of a systemic reconciliation rule or expires, the overlap
            # must be re-evaluated normally.
            cached = next((
                item for item in previous
                if item.get("class") == "export_akn"
                and item.get("sources") == {a: sources[x][1], b: sources[y][1]}
                and item.get("selected") in (a, b)
                and isinstance(item.get("evidence_sha256"), str)
            ), None)
        if (
            a != b and reason is None and not cached and left[2] == right[2]
            and a_archive[-2:] in {"-M", "-O"} and b_archive[-2:] in {"-M", "-O"}
        ):
            for rowid in (x, y):
                if rowid not in renditions:
                    renditions[rowid] = _rendition(bodies[rowid])
            if renditions[x] == renditions[y]:
                reason = "resa"
        if (
            a != b and reason is None and not cached and left[2] == right[2]
            and (a_archive.endswith("-V") or b_archive.endswith("-V"))
            and a_archive[-2:] in {"-M", "-V"} and b_archive[-2:] in {"-M", "-V"}
        ):
            for rowid in (x, y):
                if rowid not in plains:
                    plains[rowid] = _plain(bodies[rowid])
            if plains[x] == plains[y]:
                if a_archive[-2:] != b_archive[-2:]:
                    selection = x if a_archive.endswith("-V") else y
                reason = "resa"
        if a != b and reason is None and left[2] == right[2]:
            reviewed_rendition = REVIEWED_RENDITIONS.get(f"{left[1]}/{resolved_day}/{left[2]}")
            if (
                reviewed_rendition is not None
                and reviewed_rendition.mode in {"pin", "adopt"}
                and (reviewed_rendition.expires is None or reviewed_rendition.expires >= today)
            ):
                x_wording = wording_sha256("---\n---\n" + bodies[x])
                y_wording = wording_sha256("---\n---\n" + bodies[y])
                if (
                    x_wording == reviewed_rendition.previous_wording_sha256
                    and y_wording == reviewed_rendition.wording_sha256
                ):
                    if reviewed_rendition.mode == "pin":
                        selection, reason, pinned_review = x, "testo_fissato", reviewed_rendition
                    else:
                        selection, reason, pinned_review = y, "resa_adottata", reviewed_rendition
                elif (
                    y_wording == reviewed_rendition.previous_wording_sha256
                    and x_wording == reviewed_rendition.wording_sha256
                ):
                    if reviewed_rendition.mode == "pin":
                        selection, reason, pinned_review = y, "testo_fissato", reviewed_rendition
                    else:
                        selection, reason, pinned_review = x, "resa_adottata", reviewed_rendition
        if a != b and reason is None:
            for winner, loser in ((x, y), (y, x)):
                pin = overlap_digest((identity, day, sources[winner], sources[loser]))
                reviewed = OVERLAP_EXCEPTIONS.get(pin)
                if reviewed and (reviewed.expires is None or reviewed.expires >= today):
                    selection, reason, review = winner, "eccezione_revisionata", reviewed
                    break
        if reason is None and a != b and identity[1] in DIRECT_OVERLAPS:
            if cached:
                selection = x if cached["selected"] == a else y
                evidence = cached["evidence_sha256"]
            else:
                selection, evidence = _direct_overlap(
                    db, direct, download, identity, day, left[1], (x, y), sources,
                )
            loser = y if selection == x else x
            pin = overlap_digest((identity, day, sources[selection], sources[loser]))
            arbitrations.setdefault(identity[1], []).append((pin, evidence))
            reason = "export_akn"
        if reason is None:
            raise QualityGateError(
                f"Conflicting collections for {identity[0]} ({identity[1]}) on {day}: "
                f"{a} [{sources[x][1]}] and {b} [{sources[y][1]}]"
            )
        decision: dict = {"collections": [a, b], "class": reason}
        if selection is not None:
            rejected.add(y if selection == x else x)
            decision["selected"] = a if selection == x else b
        if reason == "export_akn":
            decision.update(sources={a: sources[x][1], b: sources[y][1]}, evidence_sha256=evidence)
        elif review is not None:
            decision["reason"] = review.reason
            if review.expires:
                decision["expires"] = review.expires.isoformat()
            decision["sources"] = {a: sources[x][1], b: sources[y][1]}
            if review.reference:
                decision["reference"] = review.reference
            if review.evidence_sha256:
                decision["evidence_sha256"] = review.evidence_sha256
        elif pinned_review is not None:
            decision["reason"] = pinned_review.reason
            if pinned_review.expires:
                decision["expires"] = pinned_review.expires.isoformat()
        decisions.append(decision)
    available = [item for _, _, item in candidates if item[3] not in rejected]
    if not available:
        raise QualityGateError(f"Contradictory overlap reviews for {identity[0]} on {day}")
    preferred = max(available, key=lambda item: len(item[0]))
    return (resolved_day, *preferred[1:]), decisions


def _plan(
    db: sqlite3.Connection,
    archives: dict,
    until: date,
    direct: Path,
    download: bool,
    fingerprints: dict,
    assigned: Stems,
    previous_overlaps: dict | None = None,
) -> tuple[list[tuple], dict]:
    report: dict = {
        "until": str(until), "plan_version": PLAN_VERSION, "collections": {},
        "unresolved": [], "future_versions": 0,
        "catalog_exceptions": {}, "overlap_reconciliations": {},
    }
    today = datetime.now(ROME).date()
    deadlines: list[str] = []
    review_expiries: list[str] = []
    owners = {stem: identity for identity, stem in assigned.items()}
    changes: dict[tuple[ActKey, str], OverlapCandidate] = {}
    overlapping: dict[tuple[ActKey, str], list[OverlapCandidate]] = {}
    reconciled_originals: dict[int, str] = {}
    for name in sorted(archives, key=lambda n: (n != "Codici", n)):
        key = _key(name)
        formats = "".join(sorted(archives[name]))
        inventories: dict[str, set[ActKey]] = {}
        for kind in formats:
            archive = f"{key}-{kind}"
            path = archives[name][kind]
            try:
                with ZipFile(path) as source:
                    names = _members(source)
                    directories = {m.filename for m in source.infolist() if m.is_dir()}
            except BadZipFile as exc:
                raise QualityGateError(f"{name}-{kind}: invalid ZIP archive") from exc
            indexed_names = [member for (member,) in db.execute(
                "SELECT member FROM versions WHERE archive=? ORDER BY member", (archive,)
            )]
            if names != indexed_names:
                raise QualityGateError(f"{name}-{kind}: indexed members differ from the ZIP")
            members: set[ActKey] = set(db.execute(
                "SELECT DISTINCT urn,code,publication FROM versions WHERE archive=?", (archive,)
            ))
            count = fingerprints.get(archive, {}).get("numero_atti", 0)
            if len(members) < count:
                exception = CATALOG_EXCEPTIONS.get((name, kind))
                empty = directories - {member.rpartition("/")[0] + "/" for member in names}
                if (
                    exception is None
                    or (exception.expires is not None and exception.expires < today)
                    or empty != exception.empty_directories
                    or count - len(members) != exception.shortfall
                    or len(members) < exception.min_found
                ):
                    raise QualityGateError(
                        f"{name}-{kind}: expected {count} acts, found {len(members)}"
                    )
                report["catalog_exceptions"][f"{name}-{kind}"] = {
                    "expected": count,
                    "found": len(members),
                    "shortfall": exception.shortfall,
                    "empty_directories": sorted(empty),
                    "reason": exception.reason,
                }
                if exception.expires:
                    expiry_day = exception.expires.isoformat()
                    report["catalog_exceptions"][f"{name}-{kind}"]["expires"] = expiry_day
                    review_expiries.append(expiry_day)
            inventories[kind] = members
        acts = inventories.get("M", set()) | inventories.get("O", set())
        stems = _stems(acts)
        identities = {stem: identity for identity, stem in stems.items()}
        if len(identities) != len(stems):
            raise QualityGateError(f"Conflicting historical paths: {name}")
        if formats == "V":
            report["unresolved"].append(f"{name}: V alone cannot date a version")
            continue
        evidence = direct if key == "Codici" else direct / key
        evidence.mkdir(parents=True, exist_ok=True)
        row = db.execute("SELECT plan FROM plans WHERE name=?", (name,)).fetchone()
        saved = json.loads(row[0]) if row else {}
        saved_details = saved.get("details", {})
        expiry = saved_details.get("review_expires")
        if (
            saved.get("version") == PLAN_VERSION
            and saved.get("formats") == formats
            and all(members == acts for members in inventories.values())
            and "inventory_exception" not in saved_details
            and saved["until"] <= str(until)
            and (not saved["due"] or saved["due"] > str(until))
            and (expiry is None or expiry >= str(today))
            and (
                "review_expires" in saved_details
                or not any(
                    act.get("reconciliation") == "eccezione_revisionata"
                    for act in saved_details["acts"].values()
                )
            )
        ):
            events, details = saved["events"], saved["details"]
            next_due = saved["due"]
        else:
            events, details = _timeline(
                db,
                until,
                evidence,
                download,
                collection=key,
                formats=formats,
                continuous=True,
                stems=stems,
                collection_name=name,
            )
            due = []
            for kind in formats:
                for table, field in (("versions", "day"), ("dates", "entry")):
                    (next_day,) = db.execute(
                        f"SELECT min({field}) FROM {table} WHERE archive=? AND {field}>?",
                        (f"{key}-{kind}", str(until)),
                    ).fetchone()
                    if next_day:
                        due.append(next_day)
            if details.get("pending_today"):
                due.append(str(until))
            next_due = min(due, default=None)
            if not any(a["resolution"].get("unresolved") for a in details["acts"].values()):
                plan = dict(
                    version=PLAN_VERSION,
                    events=events,
                    details=details,
                    formats=formats,
                    until=str(until),
                    due=next_due,
                )
                db.execute("INSERT OR REPLACE INTO plans VALUES (?,?)", (name, json.dumps(plan)))
                db.commit()
        if next_due:
            deadlines.append(next_due)
        if expiry := details.get("review_expires"):
            review_expiries.append(expiry)
        if details.get("pending_today"):
            report["pending_today"] = True
        report["collections"][name] = {
            "formats": formats,
            "acts": details["acts"],
            "excluded_baseline": details.get("excluded_baseline", []),
        }
        if "inventory_exception" in details:
            report["collections"][name]["inventory_exception"] = details["inventory_exception"]
        report["future_versions"] += details["future_versions"]
        for code, act in details["acts"].items():
            if act["resolution"].get("unresolved"):
                report["unresolved"].append(f"{name}/{code}")
        for day, code, event, rowid, digest in events:
            identity = identities[code]
            urn, editorial_code, publication = identity
            reconciliation = details["acts"][code].get("reconciliation")
            if event == "pubblicazione" and reconciliation:
                reconciled_originals[rowid] = key
            if identity not in assigned:
                if owners.setdefault(code, identity) != identity:
                    code = editorial_code + "-" + hashlib.sha256(urn.encode()).hexdigest()[:12]
                    if owners.setdefault(code, identity) != identity:
                        code += "-" + publication
                    if owners.setdefault(code, identity) != identity:
                        raise QualityGateError(f"Conflicting historical path: {code}")
                assigned[identity] = code
            code = assigned[identity]
            item = (day, code, event, rowid, digest, urn, publication)
            change = identity, day[:10]
            candidate = name, formats, item
            first = changes.setdefault(change, candidate)
            if first != candidate:
                overlapping.setdefault(change, [first]).append(candidate)
    if report["unresolved"]:
        raise QualityGateError(f"Unresolved Normattiva history: {report['unresolved']}")
    merged = [item for change, (_, _, item) in changes.items() if change not in overlapping]
    arbitrations: dict[str, list[tuple[str, str]]] = {}
    for (identity, day), candidates in overlapping.items():
        previous = (previous_overlaps or {}).get(assigned[identity], {}).get(day, [])
        item, decisions = _resolve_overlap(
            db, identity, day, candidates, reconciled_originals, today,
            direct / "overlaps", download, previous, arbitrations,
        )
        merged.append(item)
        if decisions:
            report["overlap_reconciliations"].setdefault(item[1], {})[day] = decisions
            review_expiries.extend(d["expires"] for d in decisions if "expires" in d)
    for code, pairs in arbitrations.items():
        if _arbitration_digest(pairs) not in DIRECT_OVERLAPS[code]:
            raise QualityGateError(f"Unreviewed overlap or direct export for {code}")
    report["next_due"] = min(deadlines, default=None)
    report["review_expires"] = min(review_expiries, default=None)
    return sorted(
        merged, key=lambda e: (event_time(e[0]).timestamp(), e[0], e[1])
    ), report


def _committed_markdown(
    cwd: str,
    parent: str,
    code: str,
    day: str,
    event: str,
    commits_by_ts: dict[str, list[str]],
) -> str | None:
    """Return the committed Markdown for one verified event from the immutable Git history."""
    if not parent:
        return None
    if not commits_by_ts:
        for line in git(["log", "--format=%H %ct", parent], cwd).stdout.splitlines():
            commit, _, stamp = line.partition(" ")
            if commit and stamp:
                commits_by_ts.setdefault(stamp, []).append(commit)
    candidates = commits_by_ts.get(str(int(event_time(day).timestamp())), ())
    if not candidates:
        return None
    marker = f"{event} {code}"
    matched = [
        commit
        for commit in candidates
        if marker in git(["show", "-s", "--format=%B", commit], cwd).stdout.splitlines()
    ]
    if len(matched) != 1:
        return None
    shown = git(["show", f"{matched[0]}:atti/{code}.md"], cwd, check=False)
    return shown.stdout if shown.returncode == 0 else None


def _advance(
    db: sqlite3.Connection, root: Path, events: list[tuple], report: dict, dry_run: bool
) -> dict:
    repo = root / "history.git"
    if not repo.exists():
        git(["init", "--bare", "-b", "history", str(repo)], str(root))
    cwd = str(repo)
    parent = git(["rev-parse", "--verify", "--quiet", REF], cwd, check=False).stdout.strip()
    state = root / "state.json"
    pending = root / "pending.json"
    if not dry_run and pending.exists() and json.loads(pending.read_text())["head"] == parent:
        pending.replace(state)
    previous = json.loads(state.read_text()) if state.exists() else {}
    if previous.get("head", "") != parent:
        raise QualityGateError("History ref disagrees with verified checkpoint")
    accepted = previous.get("events", {})
    records = {}
    new = []
    last = {}
    publications = {}
    commits_by_ts: dict[str, list[str]] = {}
    reconciled_verified: dict[str, dict[str, str]] = {}
    body_by_rowid: dict[int, str] = {}
    all_rowids = list({rowid for _, _, _, rowid, _, _, _ in events})
    for chunk in batched(all_rowids, 900):
        placeholders = ",".join("?" for _ in chunk)
        for rid, body_sha in db.execute(
            f"SELECT rowid, body_sha256 FROM versions WHERE rowid IN ({placeholders})",
            chunk,
        ):
            body_by_rowid[rid] = body_sha
    for day, code, event, rowid, digest, urn, publication in events:
        publications[code] = publication
        key = f"{code}/{day}/{event}"
        body = body_by_rowid[rowid]
        if key in accepted:
            if (
                accepted[key][0] != urn
                or previous.get("publications", {}).get(code, publication) != publication
            ):
                raise QualityGateError(f"Previously verified text changed: {key}")
            if accepted[key][1] != body:
                committed = _committed_markdown(cwd, parent, code, day, event, commits_by_ts)
                raw = read_version_markdown(db, rowid)
                if hashlib.sha256(raw).hexdigest() != digest:
                    raise QualityGateError(f"Invalid cached Markdown: row {rowid}")
                if committed is None or not same_wording(committed, raw.decode()):
                    review = REVIEWED_RENDITIONS.get(key)
                    if (
                        committed is None
                        or review is None
                        or (review.expires is not None and review.expires < datetime.now(ROME).date())
                        or wording_sha256(committed) != review.previous_wording_sha256
                        or wording_sha256(raw.decode()) != review.wording_sha256
                    ):
                        raise QualityGateError(f"Previously verified text changed: {key}")
                    reconciled_verified[key] = {
                        "previous_body_sha256": accepted[key][1],
                        "body_sha256": accepted[key][1] if review.mode == "pin" else body,
                        "reviewed_rendition": review.reason,
                    }
                    if review.mode == "pin":
                        # The re-indexed edition rendered a regressed re-export:
                        # restore the verified rendition into every cached row
                        # carrying that regressed body so overlapping collections
                        # stay consistent and the snapshot keeps publishing the
                        # verified text.
                        orig_body = body
                        body = accepted[key][1]
                        digest = hashlib.sha256(committed.encode()).hexdigest()
                        if not dry_run:
                            compressed = compress_markdown_blob(committed.encode())
                            editorial_code = code.split("-", 1)[0]
                            db.execute(
                                "INSERT OR IGNORE INTO markdown_blobs VALUES (?,?)",
                                (digest, compressed),
                            )
                            db.execute(
                                "UPDATE versions SET markdown=NULL, body_sha256=?, markdown_sha256=? "
                                "WHERE rowid=?",
                                (body, digest, rowid),
                            )
                            db.execute(
                                "UPDATE versions SET markdown=NULL, body_sha256=?, markdown_sha256=? "
                                "WHERE urn=? AND code=? AND publication=? AND day=? AND event=? "
                                "AND body_sha256=?",
                                (
                                    body,
                                    digest,
                                    urn,
                                    editorial_code,
                                    publication,
                                    day[:10],
                                    event,
                                    orig_body,
                                ),
                            )
                            db.commit()
                        logger.warning(
                            "Pinned verified text for %s against the regressed re-export", key,
                        )
                    else:
                        logger.warning(
                            "Adopted reviewed wording change for %s (%s -> %s)",
                            key, accepted[key][1][:12], body[:12],
                        )
                else:
                    reconciled_verified[key] = {
                        "previous_body_sha256": accepted[key][1],
                        "body_sha256": body,
                    }
                    logger.info(
                        "Reconciled wording-identical re-export for %s (%s -> %s)",
                        key, accepted[key][1][:12], body[:12],
                    )
            else:
                digest = accepted[key][2]
        else:
            if code in previous.get("last", {}) and event_time(day) <= event_time(
                previous["last"][code]
            ):
                raise QualityGateError(f"Late revision would overwrite verified history: {key}")
            new.append((day, code, event, rowid, digest))
        records[key] = [urn, body, digest]
        last[code] = day
    if missing := accepted.keys() - records.keys():
        raise QualityGateError(f"Previously verified events disappeared: {min(missing)}")
    if not records:
        raise QualityGateError("No verifiable historical events")
    report.update(
        changes=len(records),
        added=len(new),
        acts=len(last),
        head=parent,
        commits=previous.get("commits", 0),
    )
    if reconciled_verified:
        report["verified_rendition_reconciliations"] = reconciled_verified
    if dry_run:
        return report
    if new:
        git(["update-ref", "-d", CANDIDATE], cwd)
        _write_commits(
            db,
            repo,
            new,
            ref=CANDIDATE,
            parent=parent,
            label="Codici" if list(report["collections"]) == ["Codici"] else "Normattiva",
        )
        head = git(["rev-parse", CANDIDATE], cwd).stdout.strip()
        span = f"{parent}..{head}" if parent else head
        dates = git(["log", "--reverse", "--format=%at %ct", span], cwd).stdout.splitlines()
        expected = [int(event_time(day).timestamp()) for day in dict.fromkeys(e[0] for e in new)]
        if dates != [f"{stamp} {stamp}" for stamp in expected]:
            raise QualityGateError("Unexpected history dates")
        pack_dir = repo / "objects" / "pack"
        pack_count = len(list(pack_dir.glob("*.pack"))) if pack_dir.is_dir() else 0
        if not parent or pack_count >= _REPACK_FULL_THRESHOLD:
            git(["repack", "-ad"], cwd)
            git(["fsck", "--strict"], cwd)
        else:
            git(["repack", "-d"], cwd)
        tree = dict(
            line.split("\t")[::-1] for line in git(["ls-tree", "-r", head], cwd).stdout.splitlines()
        )
        if len(tree) != len(last):
            raise QualityGateError("Unexpected historical tree size")
        for code, rowid in {e[1]: e[3] for e in new}.items():
            md = read_version_markdown(db, rowid)
            oid = hashlib.sha1(f"blob {len(md)}\0".encode() + md).hexdigest()
            if tree.get(f"atti/{code}.md") != f"100644 blob {oid}":
                raise QualityGateError(f"Git tree mismatch: {code}")
        report.update(head=head, commits=report["commits"] + len(expected))
        _save(pending, dict(
            head=head, events=records, last=last, commits=report["commits"],
            publications=publications,
        ))
        git(["update-ref", REF, head, parent or "0" * 40], cwd)
        pending.replace(state)
        git(["update-ref", "-d", CANDIDATE, head], cwd)
    elif previous.get("publications") != publications or accepted != records:
        _save(state, {**previous, "events": records, "publications": publications})
    report["identity_version"] = 2
    compact_collections = {}
    acts_payload = {}
    for cname, cdetails in report.get("collections", {}).items():
        acts_map = cdetails.get("acts")
        if isinstance(acts_map, dict):
            acts_payload[cname] = acts_map
            compact_collections[cname] = {
                k: v for k, v in cdetails.items() if k != "acts"
            } | {"act_count": len(acts_map)}
        else:
            compact_collections[cname] = cdetails
    if acts_payload:
        acts_tmp = root / "report-acts.json.gz.partial"
        with gzip.open(acts_tmp, "wt", encoding="utf-8") as stream:
            json.dump(acts_payload, stream, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
        acts_tmp.replace(root / "report-acts.json.gz")
    _save(root / "report.json", {**report, "collections": compact_collections})
    return report


def sync_history(
    root: Path,
    until: date,
    *,
    selected: set[str] | None = None,
    archives: dict[str, dict[str, Path]] | None = None,
    dry_run: bool = False,
    workers: int = WORKER_PROCESSES,
    deadline_monotonic: float | None = None,
) -> dict:
    if not START <= until <= datetime.now(ROME).date():
        raise ValueError("Invalid history cutoff")
    root = root.resolve()
    root.mkdir(parents=True, exist_ok=True)
    with (root / "sync.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return _sync(
            root, until, selected, archives, dry_run, workers,
            deadline_monotonic=deadline_monotonic,
        )


def _dir_size(path: Path) -> int:
    total = 0
    for item in path.rglob("*"):
        if item.is_file() and not item.is_symlink():
            try:
                total += item.stat().st_size
            except OSError:
                pass
    return total


def _find_matching_file(directory: Path, member: str, expected_sha256: str) -> Path | None:
    candidates = [directory / member]
    if directory.is_dir():
        candidates.extend(
            sorted(sub / member for sub in directory.iterdir() if sub.is_dir())
        )
    for candidate in candidates:
        if candidate.is_file() and sha256_file(candidate) == expected_sha256:
            return candidate
    return None


def _prune_history_cache(
    root: Path, db: sqlite3.Connection, fingerprints: dict, sources: dict[str, str],
) -> tuple[int, int, int]:
    """Remove stale archive/source editions while preserving every referenced direct XML."""
    removed_archives = 0
    removed_sources = 0
    reclaimed = 0

    archives_dir = root / "archives"
    if archives_dir.is_dir() and fingerprints:
        active_tokens = {
            hashlib.sha256(json.dumps(probe, sort_keys=True).encode()).hexdigest()
            for probe in fingerprints.values()
        }
        for entry in sorted(archives_dir.iterdir()):
            if entry.is_dir() and entry.name not in active_tokens:
                reclaimed += _dir_size(entry)
                shutil.rmtree(entry)
                removed_archives += 1

    sources_dir = root / "sources"
    if sources_dir.is_dir() and sources:
        current_edition = hashlib.sha256(
            json.dumps(sources, sort_keys=True).encode()
        ).hexdigest()
        current_dir = sources_dir / current_edition
        needed_direct = [
            (member, ssha)
            for member, ssha in db.execute(
                "SELECT member, source_sha256 FROM versions WHERE archive='direct'"
            )
            if member and "/" not in member and ".." not in member
        ]
        prior_dirs = sorted(
            sub for sub in sources_dir.iterdir() if sub.is_dir() and sub.name != current_edition
        )
        preserved = True
        for member, ssha in needed_direct:
            if _find_matching_file(current_dir, member, ssha) is not None:
                continue
            found = None
            for prior in prior_dirs:
                found = _find_matching_file(prior, member, ssha)
                if found is not None:
                    break
            if found is None:
                preserved = False
                continue
            current_dir.mkdir(parents=True, exist_ok=True)
            target = current_dir / member
            tmp = target.with_suffix(".tmp")
            shutil.copy2(found, tmp)
            tmp.replace(target)
        if preserved:
            for prior in prior_dirs:
                reclaimed += _dir_size(prior)
                shutil.rmtree(prior)
                removed_sources += 1

    if removed_archives or removed_sources:
        logger.info(
            "Pruned history cache: removed %d stale archive dirs and %d old source edition dirs (%.1f MB reclaimed)",
            removed_archives,
            removed_sources,
            reclaimed / (1024 * 1024),
        )
    return removed_archives, removed_sources, reclaimed


def _sync(
    root: Path,
    until: date,
    selected: set[str] | None,
    archives: dict | None,
    dry_run: bool,
    workers: int,
    *,
    deadline_monotonic: float | None = None,
) -> dict:
    download = archives is None
    fingerprints: dict = {}
    try:
        if archives is None:
            if deadline_monotonic is not None:
                archives, fingerprints = _discover(
                    root, selected or set(), deadline_monotonic=deadline_monotonic
                )
            else:
                archives, fingerprints = _discover(root, selected or set())
        with closing(sqlite3.connect(root / "history.sqlite")) as db:
            sources = _index(
                db,
                archives,
                fingerprints,
                workers,
                recovery_dir=root / "recovery" if download else None,
                deadline_monotonic=deadline_monotonic,
            )
            if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
                raise SnapshotDeadlineReached("history_plan")
            saved = root / "report.json"
            previous = json.loads(saved.read_text()) if saved.exists() else {}
            if previous.get("until", "") > str(until):
                raise QualityGateError("Use a separate history directory for an earlier cutoff")
            if missing := previous.get("sources", {}).keys() - sources.keys():
                raise QualityGateError(
                    f"Previously verified archives disappeared: {sorted(missing)}"
                )
            if (
                previous.get("identity_version") == 2
                and previous.get("plan_version") == PLAN_VERSION
                and previous.get("sources") == sources
                and previous.get("fingerprints") == fingerprints
                and previous.get("catalog_exceptions") == {}
                and not previous.get("overlap_reconciliations")
                and not any(
                    "inventory_exception" in details
                    for details in previous.get("collections", {}).values()
                )
                and (
                    not previous.get("review_expires")
                    or previous["review_expires"] >= str(datetime.now(ROME).date())
                )
                and previous.get("until", "") <= str(until)
                and (not previous.get("next_due") or previous["next_due"] > str(until))
                and (root / "state.json").exists()
                and not (root / "pending.json").exists()
                and previous.get("head")
                == git(["rev-parse", REF], str(root / "history.git")).stdout.strip()
            ):
                result = dict(previous, added=0, fingerprints=fingerprints, until=str(until))
                if not dry_run:
                    _save(saved, result)
            else:
                direct = root / "sources"
                if download:
                    # Do not let a cached direct export decide a different source edition.
                    edition = hashlib.sha256(
                        json.dumps(sources, sort_keys=True).encode()
                    ).hexdigest()
                    direct = direct / edition
                state = root / "state.json"
                assigned: Stems = {}
                if state.exists():
                    checkpoint = json.loads(state.read_text())
                    publications = checkpoint.get("publications", {})
                    if not publications:
                        db.execute(
                            "CREATE INDEX IF NOT EXISTS by_markdown ON versions(markdown_sha256)"
                        )
                    for key, record in checkpoint["events"].items():
                        stem = key.split("/", 1)[0]
                        code = stem.split("-", 1)[0]
                        if stem not in publications:
                            # Recover legacy paths from the verified Markdown digest.
                            dates = db.execute(
                                "SELECT DISTINCT publication FROM versions "
                                "WHERE markdown_sha256=? AND urn=? AND code=? AND publication!=''",
                                (record[2], record[0], code),
                            ).fetchall()
                            if not dates:
                                # Reviewed exports can have a synthetic member name.
                                dates = db.execute(
                                    "SELECT DISTINCT publication FROM versions "
                                    "WHERE urn=? AND code=? AND publication!='' LIMIT 2",
                                    (record[0], code),
                                ).fetchall()
                            if len(dates) != 1:
                                raise QualityGateError(f"Ambiguous verified publication: {stem}")
                            publications[stem] = dates[0][0]
                        assigned[record[0], code, publications[stem]] = stem
                    del checkpoint
                events, report = _plan(
                    db, archives, until, direct, download, fingerprints, assigned,
                    previous.get("overlap_reconciliations"),
                )
                db.commit()
                if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
                    raise SnapshotDeadlineReached("history_advance")
                report.update(sources=sources, fingerprints=fingerprints)
                result = _advance(db, root, events, report, dry_run)
            if not dry_run and download and not selected:
                _prune_history_cache(root, db, result["fingerprints"], result["sources"])
            if not dry_run:
                (root / "failure.json").unlink(missing_ok=True)
            logger.info(
                "Normattiva history: %d acts, %d new changes", result["acts"], result["added"]
            )
            return result
    except SnapshotDeadlineReached:
        raise
    except Exception as error:
        _save(root / "failure.json", {"until": str(until), "reason": str(error)})
        raise


def snapshot_archive(root: Path, report: dict, collection: dict, probe: dict) -> Path:
    """Share the exact input between snapshot discovery and the checked history."""
    params = collection_download_params(collection)
    archive = f"{_key(params['nome'])}-{params['formatoRichiesta']}"
    if report["fingerprints"].get(archive) != probe:
        raise QualityGateError(f"Normattiva changed during history build: {params['nome']}")
    token = hashlib.sha256(json.dumps(probe, sort_keys=True).encode()).hexdigest()
    path = root / "archives" / token / f"{archive}.zip"
    if sha256_file(path) != report["sources"][archive]:
        raise QualityGateError(f"Historical archive checksum mismatch: {path}")
    return path

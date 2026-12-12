"""Incremental, append-only Normattiva history. Only verified refs are exposed."""

from __future__ import annotations

import fcntl
import hashlib
import json
import sqlite3
import time
import zlib
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from contextlib import closing
from datetime import date, datetime
from pathlib import Path

import requests

from .config import WORKER_PROCESSES, logger
from .converter import SnapshotDeadlineReached, worker_mp_context
from .git_ops import git
from .history import (
    START,
    ActKey,
    Stems,
    _identities,
    _index_members,
    _schema,
    _stems,
    _timeline,
    _write_commits,
    event_time,
)
from .law_history import ROME, _body
from .normattiva import collection_download_params, fetch_predefined_collections
from .normattiva_pipeline import _collection_fingerprint, _download
from .snapshot import QualityGateError, sha256_file

REF = "refs/heads/history"
CANDIDATE = "refs/italia-corpus/candidate"


def _save(path: Path, value: dict) -> None:
    temporary = path.with_suffix(".partial")
    temporary.write_text(json.dumps(value, sort_keys=True, ensure_ascii=False) + "\n")
    temporary.replace(path)


def _key(name: str) -> str:
    return "Codici" if name == "Codici" else hashlib.sha256(name.encode()).hexdigest()


def _discover(
    root: Path,
    selected: set[str],
    *,
    deadline_monotonic: float | None = None,
) -> tuple[dict, dict]:
    """One fingerprint per format. A creation date alone never invalidates an archive."""
    inventory: dict = {}
    names: dict[str, str] = {}
    with requests.Session() as session:
        for row in fetch_predefined_collections():
            if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
                raise SnapshotDeadlineReached("history_discover")
            name = collection_download_params(row)["nome"]
            kind = str(row.get("formatoCollezione") or "").strip().upper()
            if not name or kind not in {"O", "M", "V"} or (selected and name not in selected):
                continue
            names[name] = _key(name)
            archive = f"{_key(name)}-{kind}"
            fingerprint = _collection_fingerprint(row, session)
            if archive in inventory and inventory[archive] != fingerprint:
                raise QualityGateError(f"Conflicting catalog entries for {name}-{kind}")
            inventory[archive] = fingerprint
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
    db.execute("CREATE INDEX IF NOT EXISTS versions_day ON versions(archive,day)")
    db.execute("CREATE INDEX IF NOT EXISTS dates_entry ON dates(archive,entry)")
    db.execute("CREATE TABLE IF NOT EXISTS plans (name TEXT PRIMARY KEY, plan TEXT)")
    db.execute("CREATE TABLE IF NOT EXISTS indexed (archive TEXT PRIMARY KEY, token TEXT)")
    known = dict(db.execute("SELECT * FROM sources"))
    complete = dict(db.execute("SELECT * FROM indexed"))
    sources = {}
    with ProcessPoolExecutor(workers, mp_context=worker_mp_context()) as pool:
        for name, paths in archives.items():
            identities = None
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
                if known.get(archive) != digest:
                    db.execute("DELETE FROM plans WHERE name=?", (name,))
                    db.execute("DELETE FROM indexed WHERE archive=?", (archive,))
                    for table in ("versions", "dates"):
                        db.execute(f"DELETE FROM {table} WHERE archive=?", (archive,))
                    db.execute("INSERT OR REPLACE INTO sources VALUES (?,?)", (archive, digest))
                    db.commit()
                if known.get(archive) != digest or archive not in complete:
                    if name == "Codici" and "V" in paths and identities is None:
                        identities = _identities(paths["V"])
                    if deadline_monotonic is not None or recovery_dir is not None:
                        _index_members(
                            db,
                            pool,
                            path,
                            identities,
                            recovery_dir=recovery_dir,
                            deadline_monotonic=deadline_monotonic,
                        )
                    else:
                        _index_members(db, pool, path, identities)
                db.execute("INSERT OR REPLACE INTO indexed VALUES (?,?)", (archive, token))
                db.commit()
    return sources


def _text(db: sqlite3.Connection, rowid: int) -> str:
    (blob,) = db.execute("SELECT markdown FROM versions WHERE rowid=?", (rowid,)).fetchone()
    return _body(zlib.decompress(blob).decode())


def _plan(
    db: sqlite3.Connection,
    archives: dict,
    until: date,
    direct: Path,
    download: bool,
    fingerprints: dict,
    assigned: Stems,
) -> tuple[list[tuple], dict]:
    report: dict = {"until": str(until), "collections": {}, "unresolved": [], "future_versions": 0}
    deadlines: list[str] = []
    owners = {stem: identity for identity, stem in assigned.items()}
    changes: dict[tuple[ActKey, str], tuple] = {}
    for name in sorted(archives, key=lambda n: (n != "Codici", n)):
        key = _key(name)
        formats = "".join(sorted(archives[name]))
        acts: set[ActKey] = set()
        for kind in formats:
            archive = f"{key}-{kind}"
            rows = db.execute("SELECT DISTINCT urn,code,publication FROM versions WHERE archive=?", (archive,))
            members = list(rows)
            count = fingerprints.get(archive, {}).get("numero_atti", 0)
            if count and (kind != "M" or formats == "M") and len(members) < count:
                raise QualityGateError(
                    f"{name}-{kind}: expected {count} acts, found {len(members)}"
                )
            acts.update(members)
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
        if (
            saved.get("formats") == formats
            and saved["until"] <= str(until)
            and (not saved["due"] or saved["due"] > str(until))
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
        if details.get("pending_today"):
            report["pending_today"] = True
        report["collections"][name] = {
            "formats": formats,
            "acts": details["acts"],
            "excluded_baseline": details.get("excluded_baseline", []),
        }
        report["future_versions"] += details["future_versions"]
        for code, act in details["acts"].items():
            if act["resolution"].get("unresolved"):
                report["unresolved"].append(f"{name}/{code}")
        for day, code, event, rowid, digest in events:
            identity = identities[code]
            urn, editorial_code, publication = identity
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
            old = changes.setdefault((identity, day[:10]), item)
            if old != item and _text(db, old[3]) != _text(db, rowid):
                raise QualityGateError(f"Conflicting collections for {urn} on {day}")
            if len(day) > 10 and len(old[0]) > 10 and day != old[0]:
                raise QualityGateError(f"Conflicting source timestamps for {urn} on {day}")
            if len(day) > 10 and len(old[0]) == 10:
                changes[identity, day[:10]] = item
    report["next_due"] = min(deadlines, default=None)
    if report["unresolved"]:
        raise QualityGateError(f"Unresolved Normattiva history: {report['unresolved']}")
    return sorted(
        changes.values(), key=lambda e: (event_time(e[0]).timestamp(), e[0], e[1])
    ), report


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
    for day, code, event, rowid, digest, urn, publication in events:
        publications[code] = publication
        key = f"{code}/{day}/{event}"
        (body,) = db.execute("SELECT body_sha256 FROM versions WHERE rowid=?", (rowid,)).fetchone()
        if key in accepted:
            if (
                accepted[key][:2] != [urn, body]
                or previous.get("publications", {}).get(code, publication) != publication
            ):
                raise QualityGateError(f"Previously verified text changed: {key}")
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
        git(["repack", "-ad"], cwd)
        git(["fsck", "--strict"], cwd)
        tree = dict(
            line.split("\t")[::-1] for line in git(["ls-tree", "-r", head], cwd).stdout.splitlines()
        )
        if len(tree) != len(last):
            raise QualityGateError("Unexpected historical tree size")
        for code, rowid in {e[1]: e[3] for e in new}.items():
            (blob,) = db.execute("SELECT markdown FROM versions WHERE rowid=?", (rowid,)).fetchone()
            md = zlib.decompress(blob)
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
    elif previous.get("publications") != publications:
        _save(state, {**previous, "publications": publications})
    report["identity_version"] = 2
    _save(root / "report.json", report)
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
                and previous.get("sources") == sources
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
                    db, archives, until, direct, download, fingerprints, assigned
                )
                db.commit()
                if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
                    raise SnapshotDeadlineReached("history_advance")
                report.update(sources=sources, fingerprints=fingerprints)
                result = _advance(db, root, events, report, dry_run)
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

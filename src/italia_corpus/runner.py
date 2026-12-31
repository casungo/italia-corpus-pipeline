"""Container run modes: one validated snapshot, or the check-then-run loop."""

from __future__ import annotations

import hashlib
import math
import os
import re
import shutil
import signal
import sqlite3
import subprocess
import sys
import time
from collections.abc import Iterator, Mapping
from contextlib import closing, contextmanager
from dataclasses import asdict, dataclass, fields
from datetime import datetime, timedelta, timezone
from functools import partial
from importlib import import_module
from pathlib import Path
from tempfile import TemporaryDirectory

from .config import (
    GIT_TARGET_TOKEN, GIT_TARGET_USERNAME, PUBLISH_TARGET, logger, target_repo_full_name,
)
from .dataset import load_json, write_json
from .gazzetta_archive import DEFAULT_SINCE_YEAR, DEFAULT_TEXT_WORKERS, MAX_TEXT_WORKERS, MIN_YEAR
from .git_ops import git
from .github_client import github_client, primary_token, verify_github_session
from .healthcheck import (
    heartbeat_path, read_failures, reset_stale_failures, state_path, write_failures,
    write_runner_state,
)
from .hf_publish import (
    EURLEX_TYPES, IDENTITY_FILE, INVALID_STAGE_EXIT_CODE, hf_token, normattiva_identity_index,
)
from .normattiva_pipeline import (
    SnapshotDeadlineReached, publish_normattiva_snapshot, upstream_collections_are_cached,
)
from .snapshot import QualityGateError

DEFAULT_CHECK_INTERVAL_SECONDS = 86400
DEFAULT_FULL_RUN_INTERVAL_SECONDS = 2592000
DEFAULT_RETRY_DELAY_SECONDS = 3600
DEFAULT_GAZZETTA_RETRY_DELAY_SECONDS = 900
DEFAULT_EURLEX_RETRY_DELAY_SECONDS = 900
DEFAULT_LAST_FULL_RUN_FILE = "/data/last-full-run"
HF_PUBLISH_GRACE_SECONDS = 1800
GIT_COMMIT = re.compile(r"[0-9a-f]{40}(?:[0-9a-f]{24})?")
ARCHIVE_WATERMARK = re.compile(r"[0-9a-f]{64}")


@dataclass
class HfPublication:
    repo_id: str
    pending_commit: str | None = None
    published_commit: str | None = None
    staging_dir: str | None = None
    last_error: str | None = None


@dataclass
class ArchiveHfPublication:
    repo_id: str
    pending_watermark: str | None = None
    published_watermark: str | None = None
    staging_dir: str | None = None
    last_error: str | None = None


def _run_days(raw: str) -> set[int]:
    names = ("mon", "tue", "wed", "thu", "fri", "sat", "sun")
    days = {day.strip().lower() for day in raw.split(",")}
    if not days <= set(names):
        raise SystemExit(f"RUN_DAYS must be comma-separated mon,tue,wed,thu,fri,sat,sun, got {raw!r}")
    return {names.index(day) for day in days}


def _seconds_until(
    anchor: str, now: float | None = None, days: set[int] | None = None
) -> int:
    """Seconds until the next allowed local wall-clock time, including DST changes."""
    parts = anchor.strip().split(":")
    if len(parts) != 2 or not all(p.isascii() and p.isdigit() and len(p) == 2 for p in parts):
        raise SystemExit(f"RUN_AT must be HH:MM (24h), got {anchor!r}")
    hour, minute = int(parts[0]), int(parts[1])
    if hour > 23 or minute > 59:
        raise SystemExit(f"RUN_AT must be HH:MM (24h), got {anchor!r}")
    now = time.time() if now is None else now
    current = datetime.fromtimestamp(now)
    for offset in range(8):
        target = (current + timedelta(days=offset)).replace(hour=hour, minute=minute, second=0)
        if days is not None and target.weekday() not in days:
            continue
        delay = time.mktime(target.timetuple()) - now
        if delay > 0:
            return math.ceil(delay)
    raise SystemExit("RUN_DAYS must select at least one weekday")


def _read_last_full_run(path: Path) -> int:
    try:
        value = int(path.read_text(encoding="ascii").strip())
    except (OSError, ValueError):
        return 0
    return max(value, 0)


def _seconds(name: str, default: str) -> int:
    raw = os.getenv(name, "").strip() or default
    if not (raw.isascii() and raw.isdigit()):
        raise SystemExit(f"{name} must be a whole number of seconds, got {raw!r}")
    return int(raw)


def _touch_heartbeat(path: Path) -> None:
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.touch()
    except OSError as exc:
        logger.warning("Cannot update heartbeat file %s: %s", path, exc)


def _install_sigterm_handler() -> None:
    """Exit on SIGTERM even as PID 1, where default-disposition signals are ignored."""
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))


@contextmanager
def _report_abnormal_stop(source: str = "Normattiva") -> Iterator[None]:
    try:
        yield
    except SystemExit as exc:
        if exc.code not in (0, None, 143):
            logger.error("%s stopped (%s)", source, exc.code)
        raise
    except Exception:
        logger.exception("%s stopped", source)
        raise


def _validate_hf_environment(repo_id: str | None = None) -> None:
    target = os.getenv("HF_DATASET_REPO", "").strip() if repo_id is None else repo_id.strip()
    if target:
        try:
            _hf_publish_token()
            import_module("huggingface_hub")
        except ValueError as exc:
            raise SystemExit(str(exc)) from None
        except ImportError:
            raise SystemExit(
                "Install the Hugging Face extra: pip install 'italia-corpus[hf]'"
            ) from None
        if _seconds("HF_UPLOAD_TIMEOUT_SECONDS", "3600") < 1:
            raise SystemExit("HF_UPLOAD_TIMEOUT_SECONDS must be positive")


def validate_publish_environment() -> None:
    """Fail before the first snapshot when the publish configuration is incomplete."""
    if PUBLISH_TARGET == "local" and _truthy_env("NORMATTIVA_HISTORY"):
        if _truthy_env("PUBLISH_HISTORY"):
            raise SystemExit("PUBLISH_HISTORY requires a git or github target")
        return
    if PUBLISH_TARGET == "github":
        if not primary_token():
            raise SystemExit("Set GITHUB_TOKEN, GITHUB_TOKEN_FILE, or PUBLISH_TOKEN_FILE")
        for name in ("GITHUB_USERNAME", "GITHUB_TARGET_REPO"):
            if not os.getenv(name, "").strip():
                raise SystemExit(f"Set {name}")
    elif PUBLISH_TARGET == "git":
        if not os.getenv("GIT_TARGET_URL", "").strip():
            raise SystemExit("Set GIT_TARGET_URL when PUBLISH_TARGET=git")
        if not GIT_TARGET_TOKEN:
            logger.warning("GIT_TARGET_TOKEN is empty; only ssh:// remotes will authenticate")
    else:
        raise SystemExit("PUBLISH_TARGET must be github or git")
    _validate_hf_environment()


def _hf_publish_token() -> str:
    token = hf_token()
    if not token:
        raise ValueError("HF_DATASET_REPO is set without a token in HF_TOKEN or HF_TOKEN_FILE")
    return token


HISTORY_PUSH_BATCH = 500
HISTORY_PUSH_ATTEMPTS = 3


def _history_push_targets(commits: list[str], *, initial: bool) -> list[str]:
    if not commits:
        return []
    targets: list[str] = []
    if initial and len(commits) > HISTORY_PUSH_BATCH:
        targets.append(commits[0])
        rest = commits[1:]
    else:
        rest = commits
    targets.extend(rest[HISTORY_PUSH_BATCH - 1 :: HISTORY_PUSH_BATCH])
    if not targets or targets[-1] != commits[-1]:
        targets.append(commits[-1])
    return targets


def _push_history_ref(
    cwd: str, target: str, refspec: str, *, github: bool,
) -> None:
    last_error: RuntimeError | None = None
    for attempt in range(1, HISTORY_PUSH_ATTEMPTS + 1):
        try:
            git(
                ["-c", "http.version=HTTP/1.1", "push", target, refspec],
                cwd,
                github_auth=github,
                auth_token=GIT_TARGET_TOKEN,
                auth_username=GIT_TARGET_USERNAME,
            )
            return
        except RuntimeError as exc:
            message = str(exc)
            if "non-fast-forward" in message or "fetch first" in message or "[rejected]" in message:
                raise
            last_error = exc
            if attempt < HISTORY_PUSH_ATTEMPTS:
                delay = 5 * attempt
                logger.warning(
                    "History push failed (%s), retrying in %ds (%d/%d)",
                    refspec, delay, attempt, HISTORY_PUSH_ATTEMPTS,
                )
                time.sleep(delay)
    assert last_error is not None
    raise last_error


def _publish_history(root: Path) -> None:
    from .config import GIT_TARGET_BRANCH, GIT_TARGET_URL, TARGET_REPO_NAME

    github = PUBLISH_TARGET == "github"
    target = (f"https://github.com/{target_repo_full_name(TARGET_REPO_NAME)}.git"
              if github else GIT_TARGET_URL)
    if not target or (not github and GIT_TARGET_BRANCH == "history"):
        raise QualityGateError("History requires a separate snapshot branch")
    cwd = str(root / "history.git")
    git(["fsck", "--strict"], cwd)
    remote = git(
        ["-c", "http.version=HTTP/1.1", "ls-remote", target, "refs/heads/history"],
        cwd,
        github_auth=github,
        auth_token=GIT_TARGET_TOKEN,
        auth_username=GIT_TARGET_USERNAME,
    ).stdout.strip()
    remote_head = remote.split()[0] if remote else ""
    if remote_head:
        ancestor = git(
            ["merge-base", "--is-ancestor", remote_head, "refs/heads/history"],
            cwd,
            check=False,
        )
        if ancestor.returncode != 0:
            _push_history_ref(cwd, target, "refs/heads/history:refs/heads/history", github=github)
            return
        rev_range = f"{remote_head}..refs/heads/history"
    else:
        rev_range = "refs/heads/history"
    commits = git(["rev-list", "--reverse", rev_range], cwd).stdout.splitlines()
    if not commits:
        logger.info("Normattiva history branch is already up to date on remote")
        return
    targets = _history_push_targets(commits, initial=not remote_head)
    total = len(targets)
    for index, commit in enumerate(targets, 1):
        refspec = (
            "refs/heads/history:refs/heads/history"
            if total == 1
            else f"{commit}:refs/heads/history"
        )
        if total > 1:
            logger.info("Pushing Normattiva history batch %d/%d (%s)", index, total, commit[:12])
        _push_history_ref(cwd, target, refspec, github=github)


def run_normattiva_snapshot(
    root_path: str,
    download_cache: Path,
    *,
    deadline_monotonic: float | None = None,
) -> None:
    """Run one complete snapshot for the configured publish target."""
    if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
        raise SnapshotDeadlineReached("startup")
    run_started = time.perf_counter()
    run_timings: dict[str, float] = {}
    history = _truthy_env("NORMATTIVA_HISTORY")
    history_root = download_cache / "history"
    options: dict = {}
    if deadline_monotonic is not None:
        options["deadline_monotonic"] = deadline_monotonic
    validated = history_root / "snapshot.json"
    try:
        if history:
            from .history_sync import sync_history
            from .law_history import ROME

            selected = set(_csv_env("HISTORY_COLLECTIONS"))
            if selected and PUBLISH_TARGET != "local":
                raise QualityGateError("Filtered history requires PUBLISH_TARGET=local")
            t_phase = time.perf_counter()
            try:
                if deadline_monotonic is not None:
                    report = sync_history(
                        history_root,
                        datetime.now(ROME).date(),
                        selected=selected,
                        deadline_monotonic=deadline_monotonic,
                    )
                else:
                    report = sync_history(history_root, datetime.now(ROME).date(), selected=selected)
            finally:
                run_timings["history_sync"] = time.perf_counter() - t_phase
            if PUBLISH_TARGET == "local":
                return
            if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
                raise SnapshotDeadlineReached("history")
            options["history_report"] = report
            from .config import GIT_TARGET_BRANCH, GIT_TARGET_URL, TARGET_REPO_NAME

            target = hashlib.sha256(
                repr((
                    PUBLISH_TARGET,
                    TARGET_REPO_NAME,
                    GIT_TARGET_URL,
                    GIT_TARGET_BRANCH,
                    _truthy_env("NORMATTIVA_OPENDATA_CATALOG"),
                )).encode()
            ).hexdigest()
            interval = _seconds("FULL_RUN_INTERVAL_SECONDS", str(DEFAULT_FULL_RUN_INTERVAL_SECONDS))
            check_interval = _seconds("CHECK_INTERVAL_SECONDS", str(DEFAULT_CHECK_INTERVAL_SECONDS))
            if (
                validated.exists()
                and time.time() - validated.stat().st_mtime < interval
                and validated.read_text() == target + report["head"]
                and _upstream_fresh(download_cache)
                and _opendata_catalog_fresh(download_cache, check_interval)
            ):
                if _truthy_env("PUBLISH_HISTORY"):
                    t_phase = time.perf_counter()
                    _publish_history(history_root)
                    run_timings["history_publish"] = time.perf_counter() - t_phase
                return
        gh = None
        if PUBLISH_TARGET == "github":
            gh = github_client()
            verify_github_session(gh)
        t_phase = time.perf_counter()
        try:
            if repo_id := os.getenv("HF_DATASET_REPO", "").strip():
                on_success = (
                    partial(_publish_snapshot_to_hf, repo_id=repo_id, deadline_monotonic=deadline_monotonic)
                    if deadline_monotonic is not None
                    else partial(_publish_snapshot_to_hf, repo_id=repo_id)
                )
                publish_normattiva_snapshot(
                    root_path, gh, download_cache=download_cache,
                    on_success=on_success, **options,
                )
            else:
                publish_normattiva_snapshot(root_path, gh, download_cache=download_cache, **options)
        finally:
            run_timings["snapshot"] = time.perf_counter() - t_phase
        if history:
            validated.write_text(target + report["head"])
            if _truthy_env("PUBLISH_HISTORY"):
                t_phase = time.perf_counter()
                _publish_history(history_root)
                run_timings["history_publish"] = time.perf_counter() - t_phase
    finally:
        if run_timings:
            total = max(time.perf_counter() - run_started, 1e-9)
            parts = " ".join(
                f"{name}={elapsed:.2f}s({elapsed * 100 / total:.1f}%)"
                for name, elapsed in run_timings.items()
            )
            logger.info("Normattiva run timings total=%.2fs %s", total, parts)


def _read_hf_publication(path: Path, repo_id: str) -> HfPublication:
    try:
        data = load_json(path)
        if data is not None:
            publication = HfPublication(**{
                f.name: data[f.name] for f in fields(HfPublication) if f.name in data
            })
            for commit in (publication.pending_commit, publication.published_commit):
                if commit is not None and not GIT_COMMIT.fullmatch(commit):
                    raise ValueError("Invalid Git commit")
            return publication
    except (OSError, TypeError, ValueError) as exc:
        logger.warning(
            "Cannot read Normattiva Hugging Face publication state (%s)", type(exc).__name__
        )
    return HfPublication(repo_id)


def _hf_stage(path: Path, commit: str) -> Path:
    return path.parent / "hf-pending" / commit / "stage"


def _remove_hf_stage(stage: Path) -> None:
    try:
        shutil.rmtree(stage.parent)
    except FileNotFoundError:
        pass
    except OSError as exc:
        logger.warning("Cannot remove Hugging Face staging files (%s)", type(exc).__name__)


def _hf_timeout_for_deadline(deadline_monotonic: float | None) -> int | None:
    configured = _seconds("HF_UPLOAD_TIMEOUT_SECONDS", "3600")
    if deadline_monotonic is None:
        return configured
    now = time.monotonic()
    if now >= deadline_monotonic:
        return None
    hard_cap = max(60, int((deadline_monotonic + HF_PUBLISH_GRACE_SECONDS) - now))
    return min(configured, hard_cap)


def _run_hf_publish(
    stage: Path,
    repo_id: str,
    snapshot: Path | None = None,
    *,
    timeout_seconds: int | None = None,
) -> None:
    if snapshot is None:
        source = ["--reuse-stage"]
    else:
        source = ["--normattiva", str(snapshot)]
        artifacts_dir = snapshot.parent / "artifacts"
        if (
            (artifacts_dir / "corpus.parquet").is_file()
            and (artifacts_dir / "chunks.parquet").is_file()
            and (artifacts_dir / "manifest.json").is_file()
        ):
            source.extend(["--normattiva-artifacts", str(artifacts_dir)])
    timeout = (
        _seconds("HF_UPLOAD_TIMEOUT_SECONDS", "3600")
        if timeout_seconds is None
        else timeout_seconds
    )
    # Keep Arrow and Hub upload threads out of the process that forks snapshot workers.
    subprocess.run(
        [sys.executable, "-m", "italia_corpus", "publish-hf",
         str(stage), *source, f"--repo-id={repo_id}"],
        env=os.environ | {"HF_TOKEN": _hf_publish_token()},
        check=True,
        timeout=timeout,
    )


def _fetch_hf_snapshot(destination: Path, commit: str) -> None:
    github = PUBLISH_TARGET == "github"
    if github:
        repo = target_repo_full_name(
            os.environ["GITHUB_TARGET_REPO"], os.environ["GITHUB_USERNAME"]
        )
        url = f"https://github.com/{repo}.git"
    else:
        url = os.environ["GIT_TARGET_URL"].strip()
    object_format = "sha256" if len(commit) == 64 else "sha1"
    git(["init", "--quiet", f"--object-format={object_format}"], str(destination))
    git(
        ["fetch", "--depth=1", "--no-tags", "--", url, commit], str(destination),
        github_auth=github, auth_token=GIT_TARGET_TOKEN, auth_username=GIT_TARGET_USERNAME,
    )
    git(["checkout", "--detach", commit], str(destination))


def _attempt_hf_publication(
    path: Path,
    publication: HfPublication,
    work_root: Path,
    snapshot: Path | None = None,
    *,
    deadline_monotonic: float | None = None,
) -> None:
    commit = publication.pending_commit
    assert commit is not None
    timeout_seconds = _hf_timeout_for_deadline(deadline_monotonic)
    if timeout_seconds is None:
        logger.info(
            "Deferring Normattiva Hugging Face publication of %s until next daytime slot.",
            commit[:12],
        )
        return
    stage = _hf_stage(path, commit)
    try:
        reuse_stage = stage.exists()
        if reuse_stage:
            try:
                _run_hf_publish(stage, publication.repo_id, timeout_seconds=timeout_seconds)
            except subprocess.CalledProcessError as exc:
                if exc.returncode != INVALID_STAGE_EXIT_CODE:
                    raise
                reuse_stage = False
        if not reuse_stage:
            _remove_hf_stage(stage)
            if snapshot is not None:
                _run_hf_publish(
                    stage, publication.repo_id, snapshot, timeout_seconds=timeout_seconds
                )
            else:
                with TemporaryDirectory(prefix="hf-snapshot-", dir=work_root) as temporary:
                    source = Path(temporary)
                    _fetch_hf_snapshot(source, commit)
                    _run_hf_publish(
                        stage, publication.repo_id, source, timeout_seconds=timeout_seconds
                    )
    except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as exc:
        if not stage.exists():
            _remove_hf_stage(stage)
        publication.last_error = type(exc).__name__
        write_runner_state(path, asdict(publication))
        logger.warning("Normattiva Hugging Face publication failed (%s)", type(exc).__name__)
    else:
        publication.published_commit = commit
        publication.pending_commit = publication.staging_dir = publication.last_error = None
        write_runner_state(path, asdict(publication))
        _remove_hf_stage(stage)


def _publish_snapshot_to_hf(
    snapshot: Path,
    *,
    repo_id: str,
    deadline_monotonic: float | None = None,
) -> None:
    try:
        checkout = snapshot.parent / "repo"
        if not (checkout / ".git").exists():
            timeout_seconds = _hf_timeout_for_deadline(deadline_monotonic)
            if timeout_seconds is None:
                logger.info("Skipping Normattiva Hugging Face publication after daily cutoff.")
                return
            # Callers without a Git checkout have no revision to recover on restart.
            with TemporaryDirectory(prefix="hf-snapshot-", dir=snapshot.parent) as temporary:
                _run_hf_publish(
                    Path(temporary) / "stage", repo_id, snapshot, timeout_seconds=timeout_seconds
                )
            return
        commit = git(["rev-parse", "HEAD"], str(checkout)).stdout.strip()
        if not GIT_COMMIT.fullmatch(commit):
            raise ValueError("Invalid Git commit")
        path = heartbeat_path().with_name(".hf-state.json")
        publication = _read_hf_publication(path, repo_id)
        previous_pending = publication.pending_commit
        if publication.repo_id != repo_id:
            publication = HfPublication(repo_id)
        if publication.published_commit == commit:
            return
        publication.pending_commit = commit
        publication.staging_dir = str(_hf_stage(path, commit))
        if previous_pending != commit:
            publication.last_error = None
        write_runner_state(path, asdict(publication))
        if previous_pending is not None and previous_pending != commit:
            _remove_hf_stage(_hf_stage(path, previous_pending))
        _attempt_hf_publication(
            path, publication, snapshot.parent, snapshot, deadline_monotonic=deadline_monotonic
        )
    except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as exc:
        logger.warning("Normattiva Hugging Face publication failed (%s)", type(exc).__name__)


def _retry_hf_publication(
    work_root: Path,
    heartbeat: Path,
    *,
    deadline_monotonic: float | None = None,
) -> None:
    if repo_id := os.getenv("HF_DATASET_REPO", "").strip():
        path = heartbeat.with_name(".hf-state.json")
        publication = _read_hf_publication(path, repo_id)
        if publication.repo_id != repo_id:
            return
        try:
            if publication.published_commit is not None:
                _remove_hf_stage(_hf_stage(path, publication.published_commit))
            if (
                publication.pending_commit
                and publication.pending_commit != publication.published_commit
            ):
                _attempt_hf_publication(
                    path, publication, work_root, deadline_monotonic=deadline_monotonic
                )
        except (OSError, ValueError) as exc:
            logger.warning(
                "Cannot update Normattiva Hugging Face publication state (%s)", type(exc).__name__
            )


def _snapshot_attempt(
    root_path: str,
    download_cache: Path,
    heartbeat: Path,
    *,
    deadline_monotonic: float | None = None,
) -> None:
    state = state_path(heartbeat)
    _touch_heartbeat(heartbeat)
    try:
        if deadline_monotonic is not None:
            run_normattiva_snapshot(
                root_path, download_cache, deadline_monotonic=deadline_monotonic
            )
        else:
            run_normattiva_snapshot(root_path, download_cache)
    except SnapshotDeadlineReached:
        raise
    except Exception:
        try:
            write_failures(state, read_failures(state) + 1)
        except (OSError, ValueError) as state_error:
            logger.warning("Cannot update Normattiva runner state %s: %s", state, state_error)
        raise
    else:
        try:
            write_failures(state, 0)
        except OSError as exc:
            logger.warning("Cannot reset Normattiva runner state %s: %s", state, exc)
    finally:
        _touch_heartbeat(heartbeat)


def _opendata_catalog_fresh(download_cache: Path, max_age_seconds: int) -> bool:
    if not _truthy_env("NORMATTIVA_OPENDATA_CATALOG"):
        return True
    status_path = download_cache / "opendata" / "status.json"
    try:
        data = load_json(status_path)
    except (OSError, TypeError, ValueError):
        return False
    if not isinstance(data, dict) or data.get("complete") is not True:
        return False
    checked_at = data.get("checked_at")
    if not isinstance(checked_at, str) or not checked_at.strip():
        return False
    try:
        parsed = datetime.fromisoformat(checked_at.strip())
    except ValueError:
        return False
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return (datetime.now(timezone.utc) - parsed).total_seconds() < max_age_seconds


def _upstream_fresh(download_cache: Path) -> bool:
    """Treat a failed upstream check as needing a full snapshot, like the shell did."""
    try:
        return upstream_collections_are_cached(download_cache)
    except Exception as exc:
        logger.warning("Normattiva upstream check failed (%s); running a full snapshot.", exc)
        return False


def run_normattiva_once(root_path: str, download_cache: Path) -> None:
    """Validate configuration, run one full snapshot, and return."""
    with _report_abnormal_stop():
        _install_sigterm_handler()
        validate_publish_environment()
        Path(root_path).mkdir(parents=True, exist_ok=True)
        download_cache.mkdir(parents=True, exist_ok=True)
    _snapshot_attempt(root_path, download_cache, heartbeat_path())


@_report_abnormal_stop()
def run_normattiva_loop(root_path: str, download_cache: Path) -> None:
    """Check Normattiva on the configured schedule and run a snapshot when needed."""
    _install_sigterm_handler()
    validate_publish_environment()
    check_interval = _seconds("CHECK_INTERVAL_SECONDS", str(DEFAULT_CHECK_INTERVAL_SECONDS))
    full_run_interval = _seconds(
        "FULL_RUN_INTERVAL_SECONDS",
        os.getenv("RUN_INTERVAL_SECONDS", "").strip() or str(DEFAULT_FULL_RUN_INTERVAL_SECONDS),
    )
    retry_delay = _seconds("RETRY_DELAY_SECONDS", str(DEFAULT_RETRY_DELAY_SECONDS))
    run_at = os.getenv("RUN_AT", "09:00").strip()
    stop_at = os.getenv("NORMATTIVA_STOP_AT", "").strip()
    raw_days = os.getenv("RUN_DAYS", "mon,wed,thu").strip()
    days = _run_days(raw_days) if raw_days else None
    if days and not run_at:
        raise SystemExit("RUN_DAYS requires RUN_AT; clear both to use interval mode")
    if run_at:
        # Fail fast on a malformed anchor before the first cycle starts.
        _seconds_until(run_at, days=days)
    if stop_at:
        _parse_hhmm("NORMATTIVA_STOP_AT", stop_at)
    last_full_run = Path(os.getenv("LAST_FULL_RUN_FILE", DEFAULT_LAST_FULL_RUN_FILE))
    heartbeat = heartbeat_path()
    state = state_path(heartbeat)
    Path(root_path).mkdir(parents=True, exist_ok=True)
    download_cache.mkdir(parents=True, exist_ok=True)
    had_prior_failures = _has_prior_failures(heartbeat)
    _clear_stale_failures(state, source="Normattiva")

    def wait(seconds: int) -> None:
        deadline = time.monotonic() + seconds
        while True:
            _touch_heartbeat(heartbeat)
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return
            time.sleep(min(remaining, 3600))

    def wait_for_next_check() -> None:
        delay = _seconds_until(run_at, days=days) if run_at else check_interval
        logger.info(
            "Next Normattiva check at %s",
            time.strftime("%Y-%m-%d %H:%M:%S %Z", time.localtime(time.time() + delay)),
        )
        wait(delay)

    history = _truthy_env("NORMATTIVA_HISTORY")
    if run_at:
        if had_prior_failures and _in_run_window(run_at, stop_at, days):
            logger.info(
                "Retrying Normattiva snapshot immediately after prior failure inside active %s-%s window.",
                run_at,
                stop_at,
            )
        elif (
            not history
            or (download_cache / "history/state.json").exists()
            or (
                stop_at
                and time.monotonic()
                >= (_deadline_monotonic(stop_at, "NORMATTIVA_STOP_AT", run_at=run_at) or 0.0)
            )
        ):
            wait_for_next_check()
    while True:
        _touch_heartbeat(heartbeat)
        deadline = _deadline_monotonic(stop_at, "NORMATTIVA_STOP_AT", run_at=run_at)
        if PUBLISH_TARGET != "local":
            _retry_hf_publication(Path(root_path), heartbeat, deadline_monotonic=deadline)
        _touch_heartbeat(heartbeat)
        last = _read_last_full_run(last_full_run)
        fresh_window = last > 0 and int(time.time()) - last < full_run_interval
        if (
            not history
            and fresh_window
            and _upstream_fresh(download_cache)
            and _opendata_catalog_fresh(download_cache, check_interval)
        ):
            wait_for_next_check()
            continue
        try:
            _snapshot_attempt(
                root_path, download_cache, heartbeat, deadline_monotonic=deadline
            )
        except SnapshotDeadlineReached as exc:
            logger.info(
                "Normattiva snapshot paused at daily cutoff (%s) during phase=%s "
                "(%d/%d collections, %d checkpoints saved); waiting for next scheduled slot.",
                stop_at,
                exc.phase,
                exc.completed_collections,
                exc.total_collections,
                exc.saved_checkpoints,
            )
            wait_for_next_check()
            continue
        except Exception as exc:
            logger.error("Normattiva snapshot failed: %s", exc)
            if (run_at and not history) or (
                deadline is not None and time.monotonic() + retry_delay >= deadline
            ):
                logger.warning(
                    "Retrying Normattiva snapshot at the next scheduled check with the persisted cache."
                )
                wait_for_next_check()
            else:
                logger.warning(
                    "Retrying Normattiva snapshot in %ds with the persisted cache.", retry_delay
                )
                wait(retry_delay)
            continue
        last_full_run.parent.mkdir(parents=True, exist_ok=True)
        last_full_run.write_text(f"{int(time.time())}\n", encoding="ascii")
        wait_for_next_check()


def _truthy_env(name: str) -> bool:
    return os.getenv(name, "").strip().lower() in {"1", "true", "yes", "on"}


def _csv_env(name: str) -> tuple[str, ...]:
    raw = os.getenv(name, "").strip()
    return tuple(item.strip() for item in raw.split(",") if item.strip())


def _year_env(name: str, default: int, *, minimum: int) -> int:
    raw = os.getenv(name, "").strip()
    if not raw:
        return default
    if not (raw.isascii() and raw.isdigit()) or int(raw) < minimum:
        raise SystemExit(f"{name} must be an integer >= {minimum}, got {raw!r}")
    return int(raw)


def _source_since_years_env(name: str, *, minimum: int) -> dict[str, int] | None:
    raw = os.getenv(name, "").strip()
    if not raw:
        return None
    mapping: dict[str, int] = {}
    for entry in raw.split(","):
        item = entry.strip()
        if "=" not in item:
            raise SystemExit(
                f"{name} must be comma-separated source=year pairs with year >= {minimum}, got {raw!r}"
            )
        source_id, year_str = item.split("=", 1)
        source_id = source_id.strip()
        year_str = year_str.strip()
        if (
            not source_id
            or any(ch.isspace() for ch in source_id)
            or not (year_str.isascii() and year_str.isdigit())
            or int(year_str) < minimum
        ):
            raise SystemExit(
                f"{name} must be comma-separated source=year pairs with year >= {minimum}, got {raw!r}"
            )
        mapping[source_id] = int(year_str)
    return mapping


def _int_env(name: str, default: int, *, minimum: int, maximum: int) -> int:
    raw = os.getenv(name, "").strip()
    if not raw:
        return default
    if not (raw.isascii() and raw.isdigit()) or not (minimum <= int(raw) <= maximum):
        raise SystemExit(f"{name} must be an integer between {minimum} and {maximum}, got {raw!r}")
    return int(raw)


def _parse_hhmm(name: str, value: str) -> tuple[int, int]:
    parts = value.strip().split(":")
    if len(parts) != 2 or not all(p.isascii() and p.isdigit() and len(p) == 2 for p in parts):
        raise SystemExit(f"{name} must be HH:MM (24h), got {value!r}")
    hour, minute = int(parts[0]), int(parts[1])
    if hour > 23 or minute > 59:
        raise SystemExit(f"{name} must be HH:MM (24h), got {value!r}")
    return hour, minute


def _has_prior_failures(heartbeat: Path) -> bool:
    try:
        return read_failures(state_path(heartbeat)) > 0
    except (OSError, ValueError):
        return True


def _clear_stale_failures(state: Path, *, source: str = "Normattiva") -> int:
    try:
        cleared = reset_stale_failures(state)
    except (OSError, ValueError) as exc:
        logger.warning("Cannot inspect %s runner state %s: %s", source, state, exc)
        return 0
    if cleared:
        logger.info(
            "Cleared %d stale %s consecutive failure(s) from previous container instance.",
            cleared,
            source,
        )
    return cleared


def _in_run_window(
    run_at: str,
    stop_at: str,
    days: set[int] | None = None,
    now: float | None = None,
) -> bool:
    """Return True when local wall-clock time is inside the active [run_at, stop_at) window."""
    if not run_at or not stop_at:
        return False
    run_hm = _parse_hhmm("RUN_AT", run_at)
    stop_hm = _parse_hhmm("NORMATTIVA_STOP_AT", stop_at)
    current = datetime.fromtimestamp(time.time() if now is None else now)
    cur_hm = (current.hour, current.minute)
    if stop_hm <= run_hm:
        if cur_hm >= run_hm:
            return days is None or current.weekday() in days
        if cur_hm < stop_hm:
            return days is None or (current - timedelta(days=1)).weekday() in days
        return False
    return run_hm <= cur_hm < stop_hm and (days is None or current.weekday() in days)


def _deadline_monotonic(stop_at: str, name: str, *, run_at: str = "") -> float | None:
    if not stop_at:
        return None
    hour, minute = _parse_hhmm(name, stop_at)
    now_wall = time.time()
    now_mono = time.monotonic()
    current = datetime.fromtimestamp(now_wall)
    target = current.replace(hour=hour, minute=minute, second=0, microsecond=0)
    if run_at:
        run_hour, run_minute = _parse_hhmm("RUN_AT", run_at)
        if (hour, minute) <= (run_hour, run_minute) and (current.hour, current.minute) >= (
            run_hour, run_minute
        ):
            target += timedelta(days=1)
    remaining = time.mktime(target.timetuple()) - now_wall
    return now_mono + remaining


def _archive_hf_watermark(
    archive_dir: Path, config_name: str, normattiva_reference: Path | None = None,
) -> str | None:
    db_path = archive_dir / "archive.sqlite"
    if not db_path.is_file():
        return None
    digest = hashlib.sha256()
    count = 0
    with closing(sqlite3.connect(db_path.as_uri() + "?mode=ro", uri=True)) as db:
        if config_name == "gazzetta":
            # Bind the stage to the parser, chunking and reconciliation implementation.
            for module in ("gazzetta.py", "dataset.py", "hf_publish.py"):
                digest.update(Path(__file__).with_name(module).read_bytes())
            if normattiva_reference is not None:
                identities = normattiva_identity_index(normattiva_reference)
                for (code, day), urns in sorted(identities.items()):
                    for urn in sorted(urns):
                        digest.update(f"{code}\0{day}\0{urn}\n".encode())
                reconciled = bool(identities)
            else:
                reconciled = False
            digest.update(f"reconciled_against_normattiva={reconciled}\n".encode())
            columns = {row[1] for row in db.execute("PRAGMA table_info(acts)")}
            if {"series", "articles", "urn"} <= columns:
                rows = db.execute(
                    """
                    SELECT urn, url, json_extract(record, '$.xml_sha256')
                    FROM acts
                    WHERE status='complete' AND series IN ('sg','s1','s2','s3') AND articles > 0
                    ORDER BY urn, url
                    """
                )
            else:
                rows = db.execute(
                    """
                    SELECT json_extract(record, '$.urn'), url, json_extract(record, '$.xml_sha256')
                    FROM acts
                    WHERE status='complete'
                      AND json_extract(record, '$.series') IN ('sg','s1','s2','s3')
                      AND json_extract(record, '$.articles') > 0
                    ORDER BY json_extract(record, '$.urn'), url
                    """
                )
            for urn, url, sha in rows:
                digest.update(f"{urn}\0{url}\0{sha}\n".encode("utf-8"))
                count += 1
        elif config_name == "eurlex":
            # Bind the stage to the EUR-Lex metadata, chunking and publisher implementation.
            for module in ("eurlex_archive.py", "dataset.py", "hf_publish.py"):
                digest.update(Path(__file__).with_name(module).read_bytes())
            placeholders = ",".join("?" for _ in EURLEX_TYPES)
            rows = db.execute(
                f"""
                SELECT celex, target_celex, json_extract(record, '$.xml_sha256'),
                       json_extract(record, '$.in_force'), json_extract(record, '$.end_of_validity')
                FROM acts
                WHERE status='complete' AND doc_type IN ({placeholders})
                ORDER BY celex
                """,
                EURLEX_TYPES,
            )
            for row in rows:
                digest.update(("\0".join("" if v is None else str(v) for v in row) + "\n").encode("utf-8"))
                count += 1
        elif config_name == "parlamento":
            for module in ("parlamento_archive.py", "hf_publish.py"):
                digest.update(Path(__file__).with_name(module).read_bytes())
            for row in db.execute(
                """
                SELECT bill_id, status, approved_law_number, approved_law_date,
                       normattiva_urn, normattiva_in_corpus, title, presentation_date
                FROM bills
                ORDER BY bill_id
                """
            ):
                digest.update(("\0".join("" if v is None else str(v) for v in row) + "\n").encode("utf-8"))
                count += 1
            for doc_id, sha in db.execute(
                "SELECT doc_id, sha256 FROM akn_documents WHERE status='complete' ORDER BY doc_id"
            ):
                digest.update(f"akn\0{doc_id}\0{sha}\n".encode("utf-8"))
                count += 1
        elif config_name == "giurisprudenza":
            for module in ("giurisprudenza_archive.py", "hf_publish.py"):
                digest.update(Path(__file__).with_name(module).read_bytes())
            for row in db.execute(
                """
                SELECT decision_id, text_complete, format, ecli, title,
                       COALESCE(length(text), 0), COALESCE(length(dispositivo), 0),
                       COALESCE(length(epigrafe), 0)
                FROM decisions
                ORDER BY decision_id
                """
            ):
                digest.update(("\0".join("" if v is None else str(v) for v in row) + "\n").encode("utf-8"))
                count += 1
        elif config_name == "regioni":
            for module in ("regioni_archive.py", "hf_publish.py"):
                digest.update(Path(__file__).with_name(module).read_bytes())
            for row in db.execute(
                """
                SELECT item_id, sha256, raw_sha256, s3_urn, vigenza_status, text_complete
                FROM acts
                WHERE status='complete'
                ORDER BY item_id
                """
            ):
                digest.update(("\0".join("" if v is None else str(v) for v in row) + "\n").encode("utf-8"))
                count += 1
        elif config_name == "prassi":
            for module in ("prassi_archive.py", "hf_publish.py"):
                digest.update(Path(__file__).with_name(module).read_bytes())
            for row in db.execute(
                """
                SELECT record_id, title, published_date, format, text_complete, official_url,
                       COALESCE(length(text), 0)
                FROM records
                ORDER BY record_id
                """
            ):
                digest.update(("\0".join("" if v is None else str(v) for v in row) + "\n").encode("utf-8"))
                count += 1
        elif config_name == "lavoro_locali":
            for module in ("lavoro_locali_archive.py", "hf_publish.py"):
                digest.update(Path(__file__).with_name(module).read_bytes())
            for row in db.execute(
                """
                SELECT contract_id, codice_ccnl, title, stipula_date, decorrenza_date,
                       scadenza_date, pubblicazione_date, official_url
                FROM contracts
                ORDER BY contract_id
                """
            ):
                digest.update(("c\0" + "\0".join("" if v is None else str(v) for v in row) + "\n").encode("utf-8"))
                count += 1
            for row in db.execute(
                """
                SELECT entity_record_id, entity_name, role, person_name, effective_date
                FROM local_entities
                ORDER BY entity_record_id
                """
            ):
                digest.update(("e\0" + "\0".join("" if v is None else str(v) for v in row) + "\n").encode("utf-8"))
                count += 1
            for row in db.execute(
                """
                SELECT statute_id, entity_name, delibera_year, pdf_url
                FROM statutes
                ORDER BY statute_id
                """
            ):
                digest.update(("s\0" + "\0".join("" if v is None else str(v) for v in row) + "\n").encode("utf-8"))
                count += 1
        else:
            raise ValueError(f"unsupported archive HF config: {config_name}")
    return digest.hexdigest() if count else None


_ARCHIVE_SOURCE_LABELS = {
    "gazzetta": "Gazzetta",
    "eurlex": "EUR-Lex",
    "parlamento": "Parlamento",
    "giurisprudenza": "Giurisprudenza",
    "regioni": "Regioni",
    "prassi": "Prassi",
    "lavoro_locali": "Lavoro e fonti locali",
}


def _archive_source_label(config_name: str) -> str:
    return _ARCHIVE_SOURCE_LABELS.get(config_name, config_name)


def _read_archive_hf_publication(
    path: Path, repo_id: str, *, config_name: str = "archive",
) -> ArchiveHfPublication:
    try:
        data = load_json(path)
        if data is not None:
            publication = ArchiveHfPublication(**{
                f.name: data[f.name] for f in fields(ArchiveHfPublication) if f.name in data
            })
            for wm in (publication.pending_watermark, publication.published_watermark):
                if wm is not None and not ARCHIVE_WATERMARK.fullmatch(wm):
                    raise ValueError("Invalid archive watermark")
            return publication
    except (OSError, TypeError, ValueError) as exc:
        logger.warning(
            "Cannot read %s Hugging Face publication state (%s)",
            _archive_source_label(config_name),
            type(exc).__name__,
        )
    return ArchiveHfPublication(repo_id)


def _run_archive_hf_publish(
    stage: Path,
    repo_id: str,
    *,
    source_flag: str | None = None,
    archive_dir: Path | None = None,
    normattiva_reference: Path | None = None,
    timeout_seconds: int | None = None,
) -> None:
    if source_flag is None or archive_dir is None:
        source_args = ["--reuse-stage"]
    else:
        source_args = [source_flag, str(archive_dir)]
        if normattiva_reference is not None:
            source_args.extend(["--normattiva-reference", str(normattiva_reference)])
    timeout = (
        _seconds("HF_UPLOAD_TIMEOUT_SECONDS", "3600")
        if timeout_seconds is None
        else timeout_seconds
    )
    subprocess.run(
        [
            sys.executable, "-m", "italia_corpus", "publish-hf",
            str(stage), *source_args, f"--repo-id={repo_id}",
        ],
        env=os.environ | {"HF_TOKEN": _hf_publish_token()},
        check=True,
        timeout=timeout,
    )


def _attempt_archive_hf_publication(
    path: Path,
    publication: ArchiveHfPublication,
    archive_dir: Path,
    source_flag: str,
    config_name: str,
    *,
    normattiva_reference: Path | None = None,
    deadline_monotonic: float | None = None,
) -> None:
    watermark = publication.pending_watermark
    assert watermark is not None
    timeout_seconds = _hf_timeout_for_deadline(deadline_monotonic)
    if timeout_seconds is None:
        logger.info(
            "Deferring %s Hugging Face publication (%s) until next daytime slot.",
            config_name,
            watermark[:12],
        )
        return
    stage = _hf_stage(path, watermark)
    try:
        reuse_stage = stage.exists()
        if reuse_stage:
            try:
                _run_archive_hf_publish(stage, publication.repo_id, timeout_seconds=timeout_seconds)
            except subprocess.CalledProcessError as exc:
                if exc.returncode != INVALID_STAGE_EXIT_CODE:
                    raise
                reuse_stage = False
        if not reuse_stage:
            _remove_hf_stage(stage)
            _run_archive_hf_publish(
                stage,
                publication.repo_id,
                source_flag=source_flag,
                archive_dir=archive_dir,
                normattiva_reference=normattiva_reference,
                timeout_seconds=timeout_seconds,
            )
    except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as exc:
        if not stage.exists():
            _remove_hf_stage(stage)
        publication.last_error = type(exc).__name__
        write_runner_state(path, asdict(publication))
        logger.warning(
            "%s Hugging Face publication failed (%s)",
            _archive_source_label(config_name),
            type(exc).__name__,
        )
    else:
        publication.published_watermark = watermark
        publication.pending_watermark = publication.staging_dir = publication.last_error = None
        write_runner_state(path, asdict(publication))
        _remove_hf_stage(stage)


def _archive_hf_repo_id(prefix: str) -> str:
    explicit = os.getenv(f"{prefix}_HF_DATASET_REPO", "").strip()
    if explicit:
        return explicit
    if _truthy_env(f"{prefix}_PUBLISH_HF"):
        repo_id = os.getenv("HF_DATASET_REPO", "").strip()
        if not repo_id:
            raise SystemExit(
                f"{prefix}_PUBLISH_HF is enabled without HF_DATASET_REPO or {prefix}_HF_DATASET_REPO"
            )
        return repo_id
    return ""


def _publish_archive_to_hf(
    archive_dir: Path,
    heartbeat: Path,
    *,
    repo_id: str,
    config_name: str,
    source_flag: str,
    normattiva_reference: Path | None = None,
    deadline_monotonic: float | None = None,
) -> None:
    if not repo_id:
        return
    try:
        watermark = _archive_hf_watermark(archive_dir, config_name, normattiva_reference)
        if watermark is None:
            return
        path = heartbeat.with_name(".hf-state.json")
        publication = _read_archive_hf_publication(path, repo_id, config_name=config_name)
        previous_pending = publication.pending_watermark
        if publication.repo_id != repo_id:
            publication = ArchiveHfPublication(repo_id)
        if publication.published_watermark == watermark:
            return
        publication.pending_watermark = watermark
        publication.staging_dir = str(_hf_stage(path, watermark))
        if previous_pending != watermark:
            publication.last_error = None
        write_runner_state(path, asdict(publication))
        if previous_pending is not None and previous_pending != watermark:
            _remove_hf_stage(_hf_stage(path, previous_pending))
        _attempt_archive_hf_publication(
            path, publication, archive_dir, source_flag, config_name,
            normattiva_reference=normattiva_reference,
            deadline_monotonic=deadline_monotonic,
        )
    except (OSError, sqlite3.Error, RuntimeError, ValueError, subprocess.SubprocessError) as exc:
        logger.warning(
            "%s Hugging Face publication failed (%s)",
            _archive_source_label(config_name),
            type(exc).__name__,
        )


def _retry_archive_hf_publication(
    archive_dir: Path,
    heartbeat: Path,
    *,
    repo_id: str,
    config_name: str,
    source_flag: str,
    normattiva_reference: Path | None = None,
    deadline_monotonic: float | None = None,
) -> None:
    if not repo_id:
        return
    path = heartbeat.with_name(".hf-state.json")
    publication = _read_archive_hf_publication(path, repo_id, config_name=config_name)
    if publication.repo_id != repo_id:
        return
    try:
        if publication.published_watermark is not None:
            _remove_hf_stage(_hf_stage(path, publication.published_watermark))
        if (
            publication.pending_watermark
            and publication.pending_watermark != publication.published_watermark
        ):
            _attempt_archive_hf_publication(
                path, publication, archive_dir, source_flag, config_name,
                normattiva_reference=normattiva_reference,
                deadline_monotonic=deadline_monotonic,
            )
    except (OSError, ValueError) as exc:
        logger.warning(
            "Cannot update %s Hugging Face publication state (%s)",
            _archive_source_label(config_name),
            type(exc).__name__,
        )


def _normattiva_reference_path() -> Path | None:
    raw = os.getenv("NORMATTIVA_REFERENCE_PATH", "").strip()
    if not raw:
        return None
    path = Path(raw)
    reference = path if path.is_file() else path / IDENTITY_FILE
    if reference.suffix == ".json" and reference.is_file():
        return reference
    return path if (path / "atti").is_dir() or (path / "corpus.sqlite").is_file() else None


@_report_abnormal_stop("Gazzetta Ufficiale")
def run_gazzetta_archive_loop(
    destination: Path,
    *,
    since_year: int | None = None,
    until_year: int | None = None,
    kinds: tuple[str, ...] = ("text",),
    source_filter: tuple[str, ...] = (),
    source_since_years: Mapping[str, int] | None = None,
    max_downloads: int | None = None,
    verify: bool = False,
    pdf_workers: int = 2,
    text_workers: int = DEFAULT_TEXT_WORKERS,
    normattiva_reference: Path | None = None,
    ipv4_only: bool = False,
) -> None:
    """Continuously backfill and incrementally update the local Gazzetta Ufficiale archive."""
    from . import gazzetta_archive

    _install_sigterm_handler()
    hf_repo_id = _archive_hf_repo_id("GAZZETTA")
    _validate_hf_environment(hf_repo_id)
    check_interval = _seconds(
        "GAZZETTA_CHECK_INTERVAL_SECONDS", str(DEFAULT_CHECK_INTERVAL_SECONDS)
    )
    retry_delay = _seconds(
        "GAZZETTA_RETRY_DELAY_SECONDS", str(DEFAULT_GAZZETTA_RETRY_DELAY_SECONDS)
    )
    raw_since_year = os.getenv("GAZZETTA_SINCE_YEAR", "").strip()
    effective_since_year: int | None = (
        _year_env("GAZZETTA_SINCE_YEAR", DEFAULT_SINCE_YEAR, minimum=MIN_YEAR)
        if raw_since_year
        else since_year
    )
    env_source_since_years = _source_since_years_env("GAZZETTA_SOURCE_SINCE_YEARS", minimum=MIN_YEAR)
    effective_source_since_years = (
        env_source_since_years if env_source_since_years is not None else source_since_years
    )
    effective_text_workers = _int_env("GAZZETTA_TEXT_WORKERS", text_workers, minimum=1, maximum=MAX_TEXT_WORKERS)
    run_at = os.getenv("GAZZETTA_RUN_AT", "").strip()
    stop_at = os.getenv("GAZZETTA_STOP_AT", "").strip()
    raw_days = os.getenv("GAZZETTA_RUN_DAYS", "").strip()
    days = _run_days(raw_days) if raw_days else None
    if days and not run_at:
        raise SystemExit("GAZZETTA_RUN_DAYS requires GAZZETTA_RUN_AT")
    if run_at:
        _seconds_until(run_at, days=days)
    if stop_at:
        _parse_hhmm("GAZZETTA_STOP_AT", stop_at)

    effective_kinds = kinds
    if env_kinds := _csv_env("GAZZETTA_KINDS"):
        effective_kinds = env_kinds
    effective_sources = source_filter or _csv_env("GAZZETTA_SOURCES")

    if ipv4_only or _truthy_env("GAZZETTA_FORCE_IPV4"):
        from urllib3.util import connection

        connection.HAS_IPV6 = False
        logger.info("Gazzetta archive runner forced to IPv4 (HAS_IPV6=False)")

    heartbeat = heartbeat_path()
    state = state_path(heartbeat)
    destination.mkdir(parents=True, exist_ok=True)
    _clear_stale_failures(state, source="Gazzetta")

    def wait(seconds: int) -> None:
        deadline = time.monotonic() + seconds
        while True:
            _touch_heartbeat(heartbeat)
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return
            time.sleep(min(remaining, 3600))

    def wait_for_next_check() -> None:
        delay = _seconds_until(run_at, days=days) if run_at else check_interval
        logger.info(
            "Next Gazzetta archive check at %s",
            time.strftime("%Y-%m-%d %H:%M:%S %Z", time.localtime(time.time() + delay)),
        )
        wait(delay)

    def record_failure() -> None:
        try:
            write_failures(state, read_failures(state) + 1)
        except (OSError, ValueError) as state_error:
            logger.warning("Cannot update Gazzetta runner state %s: %s", state, state_error)

    def reset_failures() -> None:
        try:
            write_failures(state, 0)
        except OSError as state_error:
            logger.warning("Cannot reset Gazzetta runner state %s: %s", state, state_error)

    if run_at:
        wait_for_next_check()
    while True:
        _touch_heartbeat(heartbeat)
        effective_ref = normattiva_reference or _normattiva_reference_path()
        deadline = _deadline_monotonic(stop_at, "GAZZETTA_STOP_AT", run_at=run_at)
        _retry_archive_hf_publication(
            destination,
            heartbeat,
            repo_id=hf_repo_id,
            config_name="gazzetta",
            source_flag="--gazzetta",
            normattiva_reference=effective_ref,
            deadline_monotonic=deadline,
        )
        _touch_heartbeat(heartbeat)
        try:
            result = gazzetta_archive.archive(
                destination,
                since_year=effective_since_year,
                until_year=until_year,
                kinds=effective_kinds,
                source_filter=effective_sources,
                source_since_years=effective_source_since_years,
                max_downloads=max_downloads,
                verify=verify,
                pdf_workers=pdf_workers,
                text_workers=effective_text_workers,
                normattiva_reference=effective_ref,
                deadline_monotonic=deadline,
                on_progress=lambda: _touch_heartbeat(heartbeat),
            )
        except Exception as exc:
            record_failure()
            logger.error("Gazzetta archive run failed (%s): %s", type(exc).__name__, exc)
            if deadline is not None and time.monotonic() + retry_delay >= deadline:
                logger.info(
                    "Gazzetta daily window ended (%s); sleeping until next scheduled slot.",
                    stop_at,
                )
                wait_for_next_check()
            else:
                logger.warning("Retrying Gazzetta archive in %ds.", retry_delay)
                wait(retry_delay)
            continue

        _touch_heartbeat(heartbeat)
        downloaded = int(result.get("downloaded_this_run", 0) or 0)
        stopped_by_deadline = bool(result.get("stopped_by_deadline"))
        if stopped_by_deadline or result.get("bounded_or_interrupted"):
            window_ended = stopped_by_deadline or (
                deadline is not None and time.monotonic() >= deadline
            )
            if downloaded > 0:
                reset_failures()
            elif not window_ended:
                record_failure()
            if stopped_by_deadline or (
                deadline is not None and time.monotonic() + retry_delay >= deadline
            ):
                logger.info(
                    "Gazzetta archive paused at daily cutoff (%s) after %d downloads; "
                    "waiting for next scheduled slot.",
                    stop_at,
                    downloaded,
                )
                wait_for_next_check()
            else:
                logger.warning(
                    "Gazzetta archive paused after %d downloads; resuming in %ds.",
                    downloaded,
                    retry_delay,
                )
                wait(retry_delay)
            continue

        reset_failures()
        _publish_archive_to_hf(
            destination,
            heartbeat,
            repo_id=hf_repo_id,
            config_name="gazzetta",
            source_flag="--gazzetta",
            normattiva_reference=effective_ref,
            deadline_monotonic=deadline,
        )
        logger.info("Gazzetta archive cycle complete (%d new downloads).", downloaded)
        wait_for_next_check()


@_report_abnormal_stop("EUR-Lex")
def run_eurlex_archive_loop(
    destination: Path,
    *,
    since_year: int = 1952,
    until_year: int | None = None,
    doc_types: tuple[str, ...] = ("R", "L"),
    workers: int = 10,
    max_downloads: int | None = None,
    verify: bool = False,
    include_repealed: bool = False,
) -> None:
    """Continuously backfill and incrementally update the local EUR-Lex Italian archive."""
    from . import eurlex_archive

    _install_sigterm_handler()
    hf_repo_id = _archive_hf_repo_id("EURLEX")
    _validate_hf_environment(hf_repo_id)
    check_interval = _seconds(
        "EURLEX_CHECK_INTERVAL_SECONDS", str(DEFAULT_CHECK_INTERVAL_SECONDS)
    )
    retry_delay = _seconds(
        "EURLEX_RETRY_DELAY_SECONDS", str(DEFAULT_EURLEX_RETRY_DELAY_SECONDS)
    )
    effective_since_year = _year_env("EURLEX_SINCE_YEAR", since_year, minimum=eurlex_archive.MIN_YEAR)
    effective_workers = _int_env("EURLEX_WORKERS", workers, minimum=1, maximum=16)
    run_at = os.getenv("EURLEX_RUN_AT", "").strip()
    stop_at = os.getenv("EURLEX_STOP_AT", "").strip()
    raw_days = os.getenv("EURLEX_RUN_DAYS", "").strip()
    days = _run_days(raw_days) if raw_days else None
    if days and not run_at:
        raise SystemExit("EURLEX_RUN_DAYS requires EURLEX_RUN_AT")
    if run_at:
        _seconds_until(run_at, days=days)
    if stop_at:
        _parse_hhmm("EURLEX_STOP_AT", stop_at)

    effective_types = doc_types
    if env_types := _csv_env("EURLEX_TYPES"):
        effective_types = tuple(value.upper() for value in env_types)
    if _truthy_env("EURLEX_INCLUDE_CORRIGENDA") and "COR" not in effective_types:
        effective_types = (*effective_types, "COR")
    effective_include_repealed = include_repealed or _truthy_env("EURLEX_INCLUDE_REPEALED")

    heartbeat = heartbeat_path()
    state = state_path(heartbeat)
    destination.mkdir(parents=True, exist_ok=True)
    _clear_stale_failures(state, source="EUR-Lex")

    def wait(seconds: int) -> None:
        deadline = time.monotonic() + seconds
        while True:
            _touch_heartbeat(heartbeat)
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return
            time.sleep(min(remaining, 3600))

    def wait_for_next_check() -> None:
        delay = _seconds_until(run_at, days=days) if run_at else check_interval
        logger.info(
            "Next EUR-Lex archive check at %s",
            time.strftime("%Y-%m-%d %H:%M:%S %Z", time.localtime(time.time() + delay)),
        )
        wait(delay)

    def record_failure() -> None:
        try:
            write_failures(state, read_failures(state) + 1)
        except (OSError, ValueError) as state_error:
            logger.warning("Cannot update EUR-Lex runner state %s: %s", state, state_error)

    def reset_failures() -> None:
        try:
            write_failures(state, 0)
        except OSError as state_error:
            logger.warning("Cannot reset EUR-Lex runner state %s: %s", state, state_error)

    if run_at:
        wait_for_next_check()
    while True:
        _touch_heartbeat(heartbeat)
        deadline = _deadline_monotonic(stop_at, "EURLEX_STOP_AT", run_at=run_at)
        _retry_archive_hf_publication(
            destination,
            heartbeat,
            repo_id=hf_repo_id,
            config_name="eurlex",
            source_flag="--eurlex",
            deadline_monotonic=deadline,
        )
        _touch_heartbeat(heartbeat)
        try:
            result = eurlex_archive.archive(
                destination,
                since_year=effective_since_year,
                until_year=until_year,
                doc_types=effective_types,
                include_repealed=effective_include_repealed,
                workers=effective_workers,
                max_downloads=max_downloads,
                verify=verify,
                deadline_monotonic=deadline,
                on_progress=lambda: _touch_heartbeat(heartbeat),
            )
        except Exception as exc:
            record_failure()
            logger.error("EUR-Lex archive run failed (%s): %s", type(exc).__name__, exc)
            if deadline is not None and time.monotonic() + retry_delay >= deadline:
                logger.info(
                    "EUR-Lex daily window ended (%s); sleeping until next scheduled slot.",
                    stop_at,
                )
                wait_for_next_check()
            else:
                logger.warning("Retrying EUR-Lex archive in %ds.", retry_delay)
                wait(retry_delay)
            continue

        _touch_heartbeat(heartbeat)
        downloaded = int(result.get("downloaded_this_run", 0) or 0)
        stopped_by_deadline = bool(result.get("stopped_by_deadline"))
        if stopped_by_deadline or result.get("bounded_or_interrupted"):
            window_ended = stopped_by_deadline or (
                deadline is not None and time.monotonic() >= deadline
            )
            if downloaded > 0:
                reset_failures()
            elif not window_ended:
                record_failure()
            if stopped_by_deadline or (
                deadline is not None and time.monotonic() + retry_delay >= deadline
            ):
                logger.info(
                    "EUR-Lex archive paused at daily cutoff (%s) after %d downloads; "
                    "waiting for next scheduled slot.",
                    stop_at,
                    downloaded,
                )
                wait_for_next_check()
            else:
                logger.warning(
                    "EUR-Lex archive paused after %d downloads; resuming in %ds.",
                    downloaded,
                    retry_delay,
                )
                wait(retry_delay)
            continue

        reset_failures()
        _publish_archive_to_hf(
            destination,
            heartbeat,
            repo_id=hf_repo_id,
            config_name="eurlex",
            source_flag="--eurlex",
            deadline_monotonic=deadline,
        )
        logger.info("EUR-Lex archive cycle complete (%d new downloads).", downloaded)
        wait_for_next_check()


def _sum_acquired(value: object) -> int:
    if isinstance(value, bool):
        return 0
    if isinstance(value, (int, float)):
        return int(value)
    if isinstance(value, Mapping):
        return sum(_sum_acquired(item) for item in value.values())
    return 0


def run_archive_loop(
    destination: Path,
    *,
    config_name: str,
    source_flag: str,
    env_prefix: str,
    run_once,
    normattiva_reference: Path | None = None,
    default_check_interval: int = DEFAULT_CHECK_INTERVAL_SECONDS,
    default_retry_delay: int = DEFAULT_RETRY_DELAY_SECONDS,
    run_immediately: bool = False,
) -> None:
    """Generic scheduled, heartbeat-monitored, HF-watermark loop for secondary archives."""
    _install_sigterm_handler()
    label = _archive_source_label(config_name)
    hf_repo_id = _archive_hf_repo_id(env_prefix)
    _validate_hf_environment(hf_repo_id)
    check_interval = _seconds(
        f"{env_prefix}_CHECK_INTERVAL_SECONDS", str(default_check_interval)
    )
    retry_delay = _seconds(
        f"{env_prefix}_RETRY_DELAY_SECONDS", str(default_retry_delay)
    )
    run_at = os.getenv(f"{env_prefix}_RUN_AT", "").strip()
    stop_at = os.getenv(f"{env_prefix}_STOP_AT", "").strip()
    raw_days = os.getenv(f"{env_prefix}_RUN_DAYS", "").strip()
    days = _run_days(raw_days) if raw_days else None
    if days and not run_at:
        raise SystemExit(f"{env_prefix}_RUN_DAYS requires {env_prefix}_RUN_AT")
    if run_at:
        _seconds_until(run_at, days=days)
    if stop_at:
        _parse_hhmm(f"{env_prefix}_STOP_AT", stop_at)

    heartbeat = heartbeat_path()
    state = state_path(heartbeat)
    destination.mkdir(parents=True, exist_ok=True)
    _clear_stale_failures(state, source=label)

    def wait(seconds: int) -> None:
        deadline = time.monotonic() + seconds
        while True:
            _touch_heartbeat(heartbeat)
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return
            time.sleep(min(remaining, 3600))

    def wait_for_next_check() -> None:
        delay = _seconds_until(run_at, days=days) if run_at else check_interval
        logger.info(
            "Next %s archive check at %s",
            label,
            time.strftime("%Y-%m-%d %H:%M:%S %Z", time.localtime(time.time() + delay)),
        )
        wait(delay)

    def record_failure() -> None:
        try:
            write_failures(state, read_failures(state) + 1)
        except (OSError, ValueError) as state_error:
            logger.warning("Cannot update %s runner state %s: %s", label, state, state_error)

    def reset_failures() -> None:
        try:
            write_failures(state, 0)
        except OSError as state_error:
            logger.warning("Cannot reset %s runner state %s: %s", label, state, state_error)

    if run_at and not run_immediately:
        wait_for_next_check()

    while True:
        _touch_heartbeat(heartbeat)
        effective_ref = normattiva_reference or _normattiva_reference_path()
        deadline = _deadline_monotonic(stop_at, f"{env_prefix}_STOP_AT", run_at=run_at)
        _retry_archive_hf_publication(
            destination,
            heartbeat,
            repo_id=hf_repo_id,
            config_name=config_name,
            source_flag=source_flag,
            normattiva_reference=None,
            deadline_monotonic=deadline,
        )
        _touch_heartbeat(heartbeat)
        try:
            result = run_once(effective_ref, deadline)
        except Exception as exc:
            record_failure()
            logger.error("%s archive run failed (%s): %s", label, type(exc).__name__, exc)
            if deadline is not None and time.monotonic() + retry_delay >= deadline:
                logger.info(
                    "%s window ended (%s); sleeping until next scheduled slot.",
                    label,
                    stop_at,
                )
                wait_for_next_check()
            else:
                logger.warning("Retrying %s archive in %ds.", label, retry_delay)
                wait(retry_delay)
            continue

        _touch_heartbeat(heartbeat)
        acquired = _sum_acquired(result.get("acquired_this_run"))
        errors = list(result.get("errors_this_run", result.get("errors")) or [])
        paused = list(result.get("paused") or [])
        has_partial = any(
            isinstance(row, Mapping) and row.get("status") in {"partial", "in_progress"}
            for row in (result.get("sync_state") or [])
        )

        if errors and acquired == 0:
            record_failure()
            logger.warning("%s archive cycle failed with %d error(s): %s", label, len(errors), errors[:3])
            if deadline is not None and time.monotonic() + retry_delay >= deadline:
                wait_for_next_check()
            else:
                wait(retry_delay)
            continue

        reset_failures()
        if acquired > 0 or not errors:
            _publish_archive_to_hf(
                destination,
                heartbeat,
                repo_id=hf_repo_id,
                config_name=config_name,
                source_flag=source_flag,
                normattiva_reference=None,
                deadline_monotonic=deadline,
            )

        needs_resume = bool(paused) or bool(errors) or (has_partial and acquired > 0)
        if needs_resume:
            hint_delay = retry_delay
            for item in paused:
                if isinstance(item, Mapping) and item.get("retry_after_seconds"):
                    hint_delay = max(retry_delay, int(float(item["retry_after_seconds"])))
            if deadline is not None and time.monotonic() + hint_delay >= deadline:
                logger.info(
                    "%s archive paused (%d acquired, %d errors, %d paused); next slot.",
                    label, acquired, len(errors), len(paused),
                )
                wait_for_next_check()
            else:
                logger.info(
                    "%s archive incomplete (%d acquired, %d errors, %d paused); continuing in %ds.",
                    label, acquired, len(errors), len(paused), hint_delay,
                )
                wait(hint_delay)
            continue

        logger.info("%s archive cycle complete (%d acquired).", label, acquired)
        wait_for_next_check()


def _int_tuple_env(name: str, default: tuple[int, ...]) -> tuple[int, ...]:
    raw = _csv_env(name)
    if not raw:
        return default
    return tuple(int(value) for value in raw)


@_report_abnormal_stop("Parlamento")
def run_parlamento_archive_loop(
    destination: Path,
    *,
    legislatures: tuple[int, ...] = (19,),
    sources: tuple[str, ...] = ("camera-elidl", "senato-sparql", "senato-akn"),
    max_items: int | None = None,
    verify: bool = False,
    normattiva_reference: Path | None = None,
) -> None:
    from . import parlamento_archive

    eff_legislatures = _int_tuple_env("PARLAMENTO_LEGISLATURES", legislatures)
    eff_sources = _csv_env("PARLAMENTO_SOURCES") or sources
    eff_max_items = (
        _int_env("PARLAMENTO_MAX_ITEMS", max_items or 0, minimum=1, maximum=1_000_000)
        if os.getenv("PARLAMENTO_MAX_ITEMS", "").strip()
        else max_items
    )

    def run_once(effective_ref: Path | None, _deadline: float | None) -> dict:
        return parlamento_archive.archive(
            destination,
            legislatures=eff_legislatures,
            sources=eff_sources,
            max_items=eff_max_items,
            verify=verify,
            normattiva_reference=effective_ref,
        )

    run_archive_loop(
        destination,
        config_name="parlamento",
        source_flag="--parlamento",
        env_prefix="PARLAMENTO",
        run_once=run_once,
        normattiva_reference=normattiva_reference,
    )


@_report_abnormal_stop("Giurisprudenza")
def run_giurisprudenza_archive_loop(
    destination: Path,
    *,
    sources: tuple[str, ...] = ("corte-costituzionale", "openga", "hudoc"),
    corte_partitions: tuple[str, ...] = ("2001_oggi", "1981_2000", "1956_1980"),
    hudoc_language: str | None = None,
    max_items: int | None = None,
    verify: bool = False,
    normattiva_reference: Path | None = None,
) -> None:
    from . import giurisprudenza_archive

    eff_sources = _csv_env("GIURISPRUDENZA_SOURCES") or sources
    eff_partitions = _csv_env("GIURISPRUDENZA_CORTE_PARTITIONS") or corte_partitions
    eff_hudoc_lang = os.getenv("GIURISPRUDENZA_HUDOC_LANGUAGE", "").strip() or hudoc_language
    eff_max_items = (
        _int_env("GIURISPRUDENZA_MAX_ITEMS", max_items or 0, minimum=1, maximum=1_000_000)
        if os.getenv("GIURISPRUDENZA_MAX_ITEMS", "").strip()
        else max_items
    )

    def run_once(effective_ref: Path | None, _deadline: float | None) -> dict:
        return giurisprudenza_archive.archive(
            destination,
            sources=eff_sources,
            corte_partitions=eff_partitions,
            hudoc_language=eff_hudoc_lang,
            max_items=eff_max_items,
            verify=verify,
            normattiva_reference=effective_ref,
        )

    run_archive_loop(
        destination,
        config_name="giurisprudenza",
        source_flag="--giurisprudenza",
        env_prefix="GIURISPRUDENZA",
        run_once=run_once,
        normattiva_reference=normattiva_reference,
    )


@_report_abnormal_stop("Prassi")
def run_prassi_archive_loop(
    destination: Path,
    *,
    sources: tuple[str, ...] | None = None,
    max_items: int | None = None,
    max_pages: int | None = None,
    full_backfill: bool = False,
    verify: bool = False,
) -> None:
    from . import prassi_archive

    eff_sources = _csv_env("PRASSI_SOURCES") or sources or prassi_archive.DEFAULT_SOURCES
    eff_max_items = (
        _int_env("PRASSI_MAX_ITEMS", max_items or 0, minimum=1, maximum=1_000_000)
        if os.getenv("PRASSI_MAX_ITEMS", "").strip()
        else max_items
    )
    eff_max_pages = (
        _int_env("PRASSI_MAX_PAGES", max_pages or 0, minimum=1, maximum=100_000)
        if os.getenv("PRASSI_MAX_PAGES", "").strip()
        else max_pages
    )
    eff_full_backfill = full_backfill or _truthy_env("PRASSI_FULL_BACKFILL")

    def run_once(_effective_ref: Path | None, _deadline: float | None) -> dict:
        return prassi_archive.archive(
            destination,
            sources=eff_sources,
            max_items=eff_max_items,
            max_pages=eff_max_pages,
            full_backfill=eff_full_backfill,
            verify=verify,
        )

    run_archive_loop(
        destination,
        config_name="prassi",
        source_flag="--prassi",
        env_prefix="PRASSI",
        run_once=run_once,
    )


@_report_abnormal_stop("Lavoro e fonti locali")
def run_lavoro_locali_archive_loop(
    destination: Path,
    *,
    sources: tuple[str, ...] | None = None,
    cnel_types: tuple[str, ...] | None = None,
    dait_datasets: tuple[str, ...] | None = None,
    statuti_max_pages: int | None = 25,
    cnel_timeout: tuple[float, float] | None = None,
    max_items: int | None = None,
    verify: bool = False,
) -> None:
    from . import lavoro_locali_archive

    eff_sources = _csv_env("LAVORO_LOCALI_SOURCES") or sources or lavoro_locali_archive.DEFAULT_SOURCES
    eff_cnel_types = _csv_env("LAVORO_LOCALI_CNEL_TYPES") or cnel_types
    eff_dait_datasets = (
        _csv_env("LAVORO_LOCALI_DAIT_DATASETS")
        or dait_datasets
        or lavoro_locali_archive.DEFAULT_DAIT_DATASETS
    )
    raw_pages = os.getenv("LAVORO_LOCALI_STATUTI_MAX_PAGES", "").strip()
    eff_statuti_pages = int(raw_pages) if raw_pages else statuti_max_pages
    eff_cnel_timeout = cnel_timeout or lavoro_locali_archive.DEFAULT_CNEL_TIMEOUT
    if raw_timeout := os.getenv("LAVORO_LOCALI_CNEL_TIMEOUT", "").strip():
        eff_cnel_timeout = (eff_cnel_timeout[0], float(raw_timeout))
    eff_max_items = (
        _int_env("LAVORO_LOCALI_MAX_ITEMS", max_items or 0, minimum=1, maximum=1_000_000)
        if os.getenv("LAVORO_LOCALI_MAX_ITEMS", "").strip()
        else max_items
    )

    def run_once(_effective_ref: Path | None, _deadline: float | None) -> dict:
        return lavoro_locali_archive.archive(
            destination,
            sources=eff_sources,
            cnel_types=eff_cnel_types,
            dait_datasets=eff_dait_datasets,
            statuti_max_pages=eff_statuti_pages,
            cnel_timeout=eff_cnel_timeout,
            max_items=eff_max_items,
            verify=verify,
        )

    run_archive_loop(
        destination,
        config_name="lavoro_locali",
        source_flag="--lavoro-locali",
        env_prefix="LAVORO_LOCALI",
        run_once=run_once,
        default_check_interval=7 * DEFAULT_CHECK_INTERVAL_SECONDS,
    )


@_report_abnormal_stop("Regioni")
def run_regioni_archive_loop(
    destination: Path,
    *,
    jurisdictions: tuple[str, ...] | None = None,
    since_year: int | None = None,
    until_year: int | None = None,
    max_items: int | None = None,
    verify: bool = False,
    reconcile_s3: Path | None = None,
    request_interval: float | None = None,
) -> None:
    from . import regioni_archive

    eff_jurisdictions = (
        _csv_env("REGIONI_JURISDICTIONS") or jurisdictions or regioni_archive.DEFAULT_JURISDICTIONS
    )
    eff_since_year = (
        _year_env("REGIONI_SINCE_YEAR", since_year or 1951, minimum=1946)
        if os.getenv("REGIONI_SINCE_YEAR", "").strip()
        else since_year
    )
    raw_interval = os.getenv("REGIONI_REQUEST_INTERVAL", "").strip()
    eff_interval = (
        float(raw_interval)
        if raw_interval
        else (request_interval if request_interval is not None else regioni_archive.DEFAULT_REQUEST_INTERVAL)
    )
    raw_s3 = os.getenv("REGIONI_RECONCILE_S3", "").strip()
    eff_s3 = Path(raw_s3) if raw_s3 else reconcile_s3
    eff_max_items = (
        _int_env("REGIONI_MAX_ITEMS", max_items or 0, minimum=1, maximum=1_000_000)
        if os.getenv("REGIONI_MAX_ITEMS", "").strip()
        else max_items
    )

    def run_once(_effective_ref: Path | None, _deadline: float | None) -> dict:
        result = regioni_archive.archive(
            destination,
            jurisdictions=eff_jurisdictions,
            since_year=eff_since_year,
            until_year=until_year,
            max_items=eff_max_items,
            verify=verify,
            request_interval=eff_interval,
        )
        if eff_s3 is not None and (eff_s3 / "archive.sqlite").is_file():
            result["reconcile_s3"] = regioni_archive.reconcile_with_s3(
                destination, eff_s3, apply=True
            )
            result["totals"]["acts_reconciled_s3"] = result["reconcile_s3"]["reconciled_total"]
            write_json(destination / "archive-status.json", result)
        return result

    run_archive_loop(
        destination,
        config_name="regioni",
        source_flag="--regioni",
        env_prefix="REGIONI",
        run_once=run_once,
    )

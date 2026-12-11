"""Container run modes: one validated snapshot, or the check-then-run loop."""

from __future__ import annotations

import math
import os
import re
import shutil
import signal
import subprocess
import sys
import time
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta
from functools import partial
from importlib import import_module
from pathlib import Path
from tempfile import TemporaryDirectory

from .alerts import send_alert
from .config import (
    GIT_TARGET_TOKEN, GIT_TARGET_USERNAME, PUBLISH_TARGET, logger, target_repo_full_name,
)
from .dataset import load_json
from .git_ops import git
from .github_client import github_client, primary_token, verify_github_session
from .healthcheck import (
    heartbeat_path, read_failures, state_path, write_failures, write_runner_state,
)
from .hf_publish import INVALID_STAGE_EXIT_CODE, hf_token
from .pipeline import extract_and_push, upstream_collections_are_cached
from .snapshot import QualityGateError

DEFAULT_CHECK_INTERVAL_SECONDS = 86400
DEFAULT_FULL_RUN_INTERVAL_SECONDS = 2592000
DEFAULT_RETRY_DELAY_SECONDS = 3600
DEFAULT_GAZZETTA_RETRY_DELAY_SECONDS = 900
DEFAULT_LAST_FULL_RUN_FILE = "/data/last-full-run"
GIT_COMMIT = re.compile(r"[0-9a-f]{40}(?:[0-9a-f]{24})?")


@dataclass
class HfPublication:
    repo_id: str
    pending_commit: str | None = None
    published_commit: str | None = None
    staging_dir: str | None = None
    last_error: str | None = None
    alerted_commit: str | None = None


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
def _report_abnormal_stop() -> Iterator[None]:
    try:
        yield
    except SystemExit as exc:
        if exc.code not in (0, None, 143):
            send_alert("runner_abnormal_stop", "error", "Italia Corpus stopped", str(exc))
        raise
    except Exception as exc:
        send_alert("runner_abnormal_stop", "error", "Italia Corpus stopped", type(exc).__name__)
        raise


def validate_publish_environment() -> None:
    """Fail before the first snapshot when the publish configuration is incomplete."""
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
    if os.getenv("HF_DATASET_REPO", "").strip():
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


def _hf_publish_token() -> str:
    token = hf_token()
    if not token:
        raise ValueError("HF_DATASET_REPO is set without a token in HF_TOKEN or HF_TOKEN_FILE")
    return token


def run_full_snapshot(root_path: str, download_cache: Path) -> None:
    """Run one complete snapshot for the configured publish target."""
    gh = None
    if PUBLISH_TARGET == "github":
        gh = github_client()
        verify_github_session(gh)
    if repo_id := os.getenv("HF_DATASET_REPO", "").strip():
        extract_and_push(
            root_path, gh, download_cache=download_cache,
            on_success=partial(_publish_snapshot_to_hf, repo_id=repo_id),
        )
    else:
        extract_and_push(root_path, gh, download_cache=download_cache)


def _read_hf_publication(path: Path, repo_id: str) -> HfPublication:
    try:
        data = load_json(path)
        if data is not None:
            publication = HfPublication(**data)
            for commit in (publication.pending_commit, publication.published_commit):
                if commit is not None and not GIT_COMMIT.fullmatch(commit):
                    raise ValueError("Invalid Git commit")
            return publication
    except (OSError, TypeError, ValueError) as exc:
        logger.warning("Cannot read Hugging Face publication state (%s)", type(exc).__name__)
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


def _run_hf_publish(stage: Path, repo_id: str, snapshot: Path | None = None) -> None:
    source = ["--reuse-stage"] if snapshot is None else ["--snapshot", str(snapshot)]
    # Keep Arrow and Hub upload threads out of the process that forks snapshot workers.
    subprocess.run(
        [sys.executable, "-m", "italia_corpus", "publish-hf",
         str(stage), *source, f"--repo-id={repo_id}"],
        env=os.environ | {"HF_TOKEN": _hf_publish_token()},
        check=True,
        timeout=_seconds("HF_UPLOAD_TIMEOUT_SECONDS", "3600"),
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
    path: Path, publication: HfPublication, work_root: Path, snapshot: Path | None = None,
) -> None:
    commit = publication.pending_commit
    assert commit is not None
    stage = _hf_stage(path, commit)
    try:
        reuse_stage = stage.exists()
        if reuse_stage:
            try:
                _run_hf_publish(stage, publication.repo_id)
            except subprocess.CalledProcessError as exc:
                if exc.returncode != INVALID_STAGE_EXIT_CODE:
                    raise
                reuse_stage = False
        if not reuse_stage:
            _remove_hf_stage(stage)
            if snapshot is not None:
                _run_hf_publish(stage, publication.repo_id, snapshot)
            else:
                with TemporaryDirectory(prefix="hf-snapshot-", dir=work_root) as temporary:
                    source = Path(temporary)
                    _fetch_hf_snapshot(source, commit)
                    _run_hf_publish(stage, publication.repo_id, source)
    except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as exc:
        if not stage.exists():
            _remove_hf_stage(stage)
        publication.last_error = type(exc).__name__
        alert = publication.alerted_commit != commit
        if alert:
            publication.alerted_commit = commit
        write_runner_state(path, asdict(publication))
        logger.warning("Hugging Face publication failed (%s)", type(exc).__name__)
        if alert:
            send_alert(
                "hf_publish_failed", "warning", "Italia Corpus Hugging Face publication failed",
                f"Upload of Git commit {commit} to {publication.repo_id} will be retried.",
                details={"commit": commit, "repo_id": publication.repo_id,
                         "exception": publication.last_error},
            )
    else:
        publication.published_commit = commit
        publication.pending_commit = publication.staging_dir = publication.last_error = None
        write_runner_state(path, asdict(publication))
        _remove_hf_stage(stage)


def _publish_snapshot_to_hf(snapshot: Path, *, repo_id: str) -> None:
    try:
        checkout = snapshot.parent / "repo"
        if not (checkout / ".git").exists():
            # Callers without a Git checkout have no revision to recover on restart.
            with TemporaryDirectory(prefix="hf-snapshot-", dir=snapshot.parent) as temporary:
                _run_hf_publish(Path(temporary) / "stage", repo_id, snapshot)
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
        _attempt_hf_publication(path, publication, snapshot.parent, snapshot)
    except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as exc:
        logger.warning("Hugging Face publication failed (%s)", type(exc).__name__)


def _retry_hf_publication(work_root: Path, heartbeat: Path) -> None:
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
                _attempt_hf_publication(path, publication, work_root)
        except (OSError, ValueError) as exc:
            logger.warning("Cannot update Hugging Face publication state (%s)", type(exc).__name__)


def _snapshot_attempt(root_path: str, download_cache: Path, heartbeat: Path) -> None:
    state = state_path(heartbeat)
    _touch_heartbeat(heartbeat)
    try:
        run_full_snapshot(root_path, download_cache)
    except Exception as exc:
        details: dict[str, object] = {"exception": type(exc).__name__}
        try:
            count = read_failures(state) + 1
            write_failures(state, count)
            details["consecutive_failures"] = count
        except (OSError, ValueError) as state_error:
            logger.warning("Cannot update runner state %s: %s", state, state_error)
        if isinstance(exc, QualityGateError):
            send_alert("snapshot_gate_failed", "error", "Italia Corpus quality gate failed",
                       str(exc), details=details)
        else:
            send_alert("snapshot_failed", "error", "Italia Corpus snapshot failed",
                       type(exc).__name__, details=details)
        raise
    else:
        try:
            write_failures(state, 0)
        except OSError as exc:
            logger.warning("Cannot reset runner state %s: %s", state, exc)
    finally:
        _touch_heartbeat(heartbeat)


def _upstream_fresh(download_cache: Path) -> bool:
    """Treat a failed upstream check as needing a full snapshot, like the shell did."""
    try:
        return upstream_collections_are_cached(download_cache)
    except Exception as exc:
        logger.warning("Upstream check failed (%s); running a full snapshot.", exc)
        return False


def run_once(root_path: str, download_cache: Path) -> None:
    """Validate configuration, run one full snapshot, and return."""
    with _report_abnormal_stop():
        _install_sigterm_handler()
        validate_publish_environment()
        Path(root_path).mkdir(parents=True, exist_ok=True)
        download_cache.mkdir(parents=True, exist_ok=True)
    _snapshot_attempt(root_path, download_cache, heartbeat_path())


@_report_abnormal_stop()
def run_loop(root_path: str, download_cache: Path) -> None:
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
    raw_days = os.getenv("RUN_DAYS", "mon,wed,thu").strip()
    days = _run_days(raw_days) if raw_days else None
    if days and not run_at:
        raise SystemExit("RUN_DAYS requires RUN_AT; clear both to use interval mode")
    if run_at:
        # Fail fast on a malformed anchor before the first cycle starts.
        _seconds_until(run_at, days=days)
    last_full_run = Path(os.getenv("LAST_FULL_RUN_FILE", DEFAULT_LAST_FULL_RUN_FILE))
    heartbeat = heartbeat_path()
    Path(root_path).mkdir(parents=True, exist_ok=True)
    download_cache.mkdir(parents=True, exist_ok=True)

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
            "Next check at %s",
            time.strftime("%Y-%m-%d %H:%M:%S %Z", time.localtime(time.time() + delay)),
        )
        wait(delay)

    if run_at:
        wait_for_next_check()
    while True:
        _touch_heartbeat(heartbeat)
        _retry_hf_publication(Path(root_path), heartbeat)
        _touch_heartbeat(heartbeat)
        last = _read_last_full_run(last_full_run)
        fresh_window = last > 0 and int(time.time()) - last < full_run_interval
        if fresh_window and _upstream_fresh(download_cache):
            wait_for_next_check()
            continue
        try:
            _snapshot_attempt(root_path, download_cache, heartbeat)
        except Exception as exc:
            logger.error("Snapshot failed: %s", exc)
            if run_at:
                logger.warning("Retrying at the next scheduled check with the persisted cache.")
                wait_for_next_check()
            else:
                logger.warning("Retrying in %ds with the persisted cache.", retry_delay)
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


@_report_abnormal_stop()
def run_gazzetta_archive_loop(
    destination: Path,
    *,
    since_year: int = 1861,
    until_year: int | None = None,
    kinds: tuple[str, ...] = ("text",),
    source_filter: tuple[str, ...] = (),
    max_downloads: int | None = None,
    verify: bool = False,
    pdf_workers: int = 2,
    ipv4_only: bool = False,
) -> None:
    """Continuously backfill and incrementally update the local Gazzetta Ufficiale archive."""
    from . import gazzetta_archive

    _install_sigterm_handler()
    check_interval = _seconds(
        "GAZZETTA_CHECK_INTERVAL_SECONDS", str(DEFAULT_CHECK_INTERVAL_SECONDS)
    )
    retry_delay = _seconds(
        "GAZZETTA_RETRY_DELAY_SECONDS", str(DEFAULT_GAZZETTA_RETRY_DELAY_SECONDS)
    )
    run_at = os.getenv("GAZZETTA_RUN_AT", "").strip()
    raw_days = os.getenv("GAZZETTA_RUN_DAYS", "").strip()
    days = _run_days(raw_days) if raw_days else None
    if days and not run_at:
        raise SystemExit("GAZZETTA_RUN_DAYS requires GAZZETTA_RUN_AT")
    if run_at:
        _seconds_until(run_at, days=days)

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

    def record_failure() -> int:
        try:
            count = read_failures(state) + 1
            write_failures(state, count)
            return count
        except (OSError, ValueError) as state_error:
            logger.warning("Cannot update runner state %s: %s", state, state_error)
            return 0

    def reset_failures() -> None:
        try:
            write_failures(state, 0)
        except OSError as state_error:
            logger.warning("Cannot reset runner state %s: %s", state, state_error)

    while True:
        _touch_heartbeat(heartbeat)
        try:
            result = gazzetta_archive.archive(
                destination,
                since_year=since_year,
                until_year=until_year,
                kinds=effective_kinds,
                source_filter=effective_sources,
                max_downloads=max_downloads,
                verify=verify,
                pdf_workers=pdf_workers,
                on_progress=lambda: _touch_heartbeat(heartbeat),
            )
        except Exception as exc:
            count = record_failure()
            logger.error("Gazzetta archive run failed (%s): %s", type(exc).__name__, exc)
            send_alert(
                "gazzetta_archive_failed",
                "error",
                "Italia Corpus Gazzetta archive failed",
                type(exc).__name__,
                details={"exception": type(exc).__name__, "consecutive_failures": count},
            )
            logger.warning("Retrying Gazzetta archive in %ds.", retry_delay)
            wait(retry_delay)
            continue

        _touch_heartbeat(heartbeat)
        downloaded = int(result.get("downloaded_this_run", 0) or 0)
        if result.get("bounded_or_interrupted"):
            if downloaded > 0:
                reset_failures()
            else:
                record_failure()
            logger.warning(
                "Gazzetta archive paused after %d downloads; resuming in %ds.",
                downloaded,
                retry_delay,
            )
            wait(retry_delay)
            continue

        reset_failures()
        logger.info("Gazzetta archive cycle complete (%d new downloads).", downloaded)
        wait_for_next_check()

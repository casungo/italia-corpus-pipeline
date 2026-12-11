"""Container run modes: one validated snapshot, or the check-then-run loop."""

from __future__ import annotations

import math
import os
import signal
import subprocess
import sys
import time
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime, timedelta
from functools import partial
from pathlib import Path

from .alerts import send_alert
from .config import GIT_TARGET_TOKEN, PUBLISH_TARGET, logger
from .github_client import github_client, primary_token, verify_github_session
from .healthcheck import heartbeat_path, read_failures, state_path, write_failures
from .hf_publish import hf_token
from .pipeline import extract_and_push, upstream_collections_are_cached
from .snapshot import QualityGateError

DEFAULT_CHECK_INTERVAL_SECONDS = 86400
DEFAULT_FULL_RUN_INTERVAL_SECONDS = 2592000
DEFAULT_RETRY_DELAY_SECONDS = 3600
DEFAULT_LAST_FULL_RUN_FILE = "/data/last-full-run"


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


def _publish_snapshot_to_hf(snapshot: Path, *, repo_id: str) -> None:
    try:
        token = hf_token()
    except ValueError as exc:
        logger.warning("Hugging Face publication failed: %s", exc)
        return
    if not token:
        logger.warning("HF_DATASET_REPO is set without HF_TOKEN or HF_TOKEN_FILE")
        return
    try:
        # Arrow and Hub clients can start native threads. Keep them out of the
        # runner, which still needs to fork workers on the next snapshot.
        subprocess.run(
            [sys.executable, "-m", "italia_corpus", "publish-hf",
             str(snapshot.parent / "hugging-face"), "--snapshot", str(snapshot),
             f"--repo-id={repo_id}"],
            env=os.environ | {"HF_TOKEN": token},
            check=True,
        )
    except (OSError, subprocess.CalledProcessError) as exc:
        logger.warning("Hugging Face publication failed (%s)", type(exc).__name__)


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
        if not run_at:
            _touch_heartbeat(heartbeat)
            time.sleep(seconds)
            return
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

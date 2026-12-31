from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

from italia_corpus import healthcheck, runner
from italia_corpus.snapshot import QualityGateError


def test_sigterm_exits_instead_of_being_ignored_as_pid1() -> None:
    runner._install_sigterm_handler()
    with pytest.raises(SystemExit) as raised:
        os.kill(os.getpid(), signal.SIGTERM)
    assert raised.value.code == 143
    signal.signal(signal.SIGTERM, signal.SIG_DFL)


def _configure_git_target(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setattr(runner, "PUBLISH_TARGET", "git")
    monkeypatch.setenv("GIT_TARGET_URL", "https://git.example.test/owner/repo.git")
    monkeypatch.setenv("LAST_FULL_RUN_FILE", str(tmp_path / "state" / "last-full-run"))
    monkeypatch.setenv("HEARTBEAT_FILE", str(tmp_path / "state" / "heartbeat"))
    monkeypatch.delenv("RUNNER_STATE_FILE", raising=False)
    monkeypatch.delenv("MAX_CONSECUTIVE_FAILURES", raising=False)
    monkeypatch.delenv("HF_DATASET_REPO", raising=False)
    monkeypatch.delenv("RUN_INTERVAL_SECONDS", raising=False)
    monkeypatch.delenv("FULL_RUN_INTERVAL_SECONDS", raising=False)
    monkeypatch.delenv("CHECK_INTERVAL_SECONDS", raising=False)
    monkeypatch.delenv("HF_UPLOAD_TIMEOUT_SECONDS", raising=False)
    monkeypatch.delenv("NORMATTIVA_HISTORY", raising=False)
    monkeypatch.delenv("NORMATTIVA_OPENDATA_CATALOG", raising=False)
    monkeypatch.delenv("NORMATTIVA_STOP_AT", raising=False)
    monkeypatch.setenv("RUN_AT", "")
    monkeypatch.setenv("RUN_DAYS", "")


def _interrupt_on_sleep(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    sleeps: list[float] = []

    def fake_sleep(seconds: float) -> None:
        sleeps.append(seconds)
        raise KeyboardInterrupt

    monkeypatch.setattr(runner.time, "sleep", fake_sleep)
    return sleeps


def test_seconds_rejects_non_numeric(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("RETRY_DELAY_SECONDS", "domani")
    with pytest.raises(SystemExit, match="RETRY_DELAY_SECONDS"):
        runner._seconds("RETRY_DELAY_SECONDS", "3600")


def test_seconds_falls_back_to_default(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("RETRY_DELAY_SECONDS", raising=False)
    assert runner._seconds("RETRY_DELAY_SECONDS", "3600") == 3600


def test_read_last_full_run_tolerates_missing_or_garbage_state(tmp_path: Path) -> None:
    missing = tmp_path / "absent"
    assert runner._read_last_full_run(missing) == 0
    garbage = tmp_path / "garbage"
    garbage.write_text("not-a-timestamp\n", encoding="ascii")
    assert runner._read_last_full_run(garbage) == 0
    negative = tmp_path / "negative"
    negative.write_text("-5\n", encoding="ascii")
    assert runner._read_last_full_run(negative) == 0


def test_validate_requires_token_for_github(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(runner, "PUBLISH_TARGET", "github")
    monkeypatch.setattr(runner, "primary_token", lambda: "")
    with pytest.raises(SystemExit, match="GITHUB_TOKEN"):
        runner.validate_publish_environment()


def test_validate_requires_github_username(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(runner, "PUBLISH_TARGET", "github")
    monkeypatch.setattr(runner, "primary_token", lambda: "token")
    monkeypatch.delenv("GITHUB_USERNAME", raising=False)
    monkeypatch.setenv("GITHUB_TARGET_REPO", "italia-corpus")
    with pytest.raises(SystemExit, match="GITHUB_USERNAME"):
        runner.validate_publish_environment()


def test_validate_requires_url_for_git(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(runner, "PUBLISH_TARGET", "git")
    monkeypatch.delenv("GIT_TARGET_URL", raising=False)
    with pytest.raises(SystemExit, match="GIT_TARGET_URL"):
        runner.validate_publish_environment()


def test_validate_rejects_unknown_target(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(runner, "PUBLISH_TARGET", "s3")
    with pytest.raises(SystemExit, match="PUBLISH_TARGET"):
        runner.validate_publish_environment()


def test_run_once_creates_directories_and_runs_snapshot(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _configure_git_target(monkeypatch, tmp_path)
    calls: list[tuple[str, Path]] = []
    monkeypatch.setattr(
        runner, "run_normattiva_snapshot", lambda root, cache: calls.append((root, cache))
    )
    root = tmp_path / "nested" / "work"
    cache = tmp_path / "nested" / "cache"
    runner.run_normattiva_once(str(root), cache)
    assert root.is_dir() and cache.is_dir()
    assert calls == [(str(root), cache)]


def test_run_loop_records_state_and_sleeps_after_snapshot(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _configure_git_target(monkeypatch, tmp_path)
    sleeps = _interrupt_on_sleep(monkeypatch)
    calls: list[str] = []
    monkeypatch.setattr(runner, "run_normattiva_snapshot", lambda root, cache: calls.append(root))
    root = tmp_path / "work"
    with pytest.raises(KeyboardInterrupt):
        runner.run_normattiva_loop(str(root), tmp_path / "cache")
    assert calls == [str(root)]
    assert sleeps == [3600]
    state = tmp_path / "state" / "last-full-run"
    assert int(state.read_text(encoding="ascii")) >= int(time.time()) - 5
    assert (tmp_path / "state" / "heartbeat").is_file()


def test_run_loop_skips_snapshot_when_upstream_is_cached(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _configure_git_target(monkeypatch, tmp_path)
    state = tmp_path / "state" / "last-full-run"
    state.parent.mkdir(parents=True)
    state.write_text(f"{int(time.time()) - 60}\n", encoding="ascii")
    sleeps = _interrupt_on_sleep(monkeypatch)
    monkeypatch.setattr(runner, "upstream_collections_are_cached", lambda cache: True)
    calls: list[str] = []
    monkeypatch.setattr(runner, "run_normattiva_snapshot", lambda root, cache: calls.append(root))
    with pytest.raises(KeyboardInterrupt):
        runner.run_normattiva_loop(str(tmp_path / "work"), tmp_path / "cache")
    assert calls == []
    assert sleeps == [3600]


def test_interval_wait_refreshes_heartbeat_hourly(monkeypatch, tmp_path):
    _configure_git_target(monkeypatch, tmp_path)
    monkeypatch.setenv("CHECK_INTERVAL_SECONDS", "8100")
    clock = [0]
    touches = []
    sleeps = []
    monkeypatch.setattr(runner.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(runner, "_touch_heartbeat", lambda path: touches.append(clock[0]))
    monkeypatch.setattr(runner, "run_normattiva_snapshot", lambda root, cache: None)

    def sleep(seconds):
        sleeps.append(seconds)
        if len(sleeps) == 4:
            raise KeyboardInterrupt
        clock[0] += seconds

    monkeypatch.setattr(runner.time, "sleep", sleep)
    monkeypatch.setattr(runner, "_upstream_fresh", lambda cache: True)
    with pytest.raises(KeyboardInterrupt):
        runner.run_normattiva_loop(str(tmp_path / "work"), tmp_path / "cache")
    assert sleeps[:3] == [3600, 3600, 900]
    assert sorted(set(touches)) == [0, 3600, 7200, 8100]


def test_run_loop_runs_snapshot_when_upstream_check_fails(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _configure_git_target(monkeypatch, tmp_path)
    state = tmp_path / "state" / "last-full-run"
    state.parent.mkdir(parents=True)
    state.write_text(f"{int(time.time()) - 60}\n", encoding="ascii")
    _interrupt_on_sleep(monkeypatch)

    def failing_check(cache: Path) -> bool:
        raise RuntimeError("network down")

    monkeypatch.setattr(runner, "upstream_collections_are_cached", failing_check)
    calls: list[str] = []
    monkeypatch.setattr(runner, "run_normattiva_snapshot", lambda root, cache: calls.append(root))
    with pytest.raises(KeyboardInterrupt):
        runner.run_normattiva_loop(str(tmp_path / "work"), tmp_path / "cache")
    assert calls == [str(tmp_path / "work")]


def test_run_loop_runs_snapshot_when_interval_expired(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _configure_git_target(monkeypatch, tmp_path)
    monkeypatch.setenv("FULL_RUN_INTERVAL_SECONDS", "30")
    state = tmp_path / "state" / "last-full-run"
    state.parent.mkdir(parents=True)
    state.write_text(f"{int(time.time()) - 60}\n", encoding="ascii")
    _interrupt_on_sleep(monkeypatch)
    monkeypatch.setattr(runner, "upstream_collections_are_cached", lambda cache: True)
    calls: list[str] = []
    monkeypatch.setattr(runner, "run_normattiva_snapshot", lambda root, cache: calls.append(root))
    with pytest.raises(KeyboardInterrupt):
        runner.run_normattiva_loop(str(tmp_path / "work"), tmp_path / "cache")
    assert calls == [str(tmp_path / "work")]


def test_run_loop_retries_after_failure(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _configure_git_target(monkeypatch, tmp_path)
    monkeypatch.setattr(runner.time, "monotonic", lambda: 0.0)
    sleeps = _interrupt_on_sleep(monkeypatch)

    def failing_snapshot(root: str, cache: Path) -> None:
        raise RuntimeError("boom")

    monkeypatch.setattr(runner, "run_normattiva_snapshot", failing_snapshot)
    heartbeat = tmp_path / "state" / "heartbeat"
    with pytest.raises(KeyboardInterrupt):
        runner.run_normattiva_loop(str(tmp_path / "work"), tmp_path / "cache")
    assert sleeps == [3600]
    assert heartbeat.is_file()
    assert healthcheck.read_failures(healthcheck.state_path(heartbeat)) == 1


def test_snapshot_failures_survive_restarts_and_reset_on_success(monkeypatch, tmp_path):
    _configure_git_target(monkeypatch, tmp_path)

    def failing_snapshot(root, cache):
        raise QualityGateError("coverage decreased")

    monkeypatch.setattr(runner, "run_normattiva_snapshot", failing_snapshot)
    for expected in [1, 2]:
        with pytest.raises(QualityGateError):
            runner.run_normattiva_once(str(tmp_path / "work"), tmp_path / "cache")
        path = healthcheck.state_path(healthcheck.heartbeat_path())
        assert healthcheck.read_failures(path) == expected
        assert healthcheck.is_healthy() is (expected == 1)

    monkeypatch.setattr(runner, "run_normattiva_snapshot", lambda root, cache: None)
    runner.run_normattiva_once(str(tmp_path / "work"), tmp_path / "cache")
    assert healthcheck.read_failures(path) == 0
    assert healthcheck.is_healthy()


def test_abnormal_stop_preserves_exit_code(monkeypatch, tmp_path):
    _configure_git_target(monkeypatch, tmp_path)
    monkeypatch.setenv("RUN_AT", "broken")
    with pytest.raises(SystemExit, match="RUN_AT"):
        runner.run_normattiva_loop(str(tmp_path / "work"), tmp_path / "cache")


def test_orderly_shutdown_preserves_exit_code(monkeypatch, tmp_path):
    _configure_git_target(monkeypatch, tmp_path)

    def stop(*args):
        raise SystemExit(143)

    monkeypatch.setattr(runner, "run_normattiva_snapshot", stop)
    with pytest.raises(SystemExit) as exc:
        runner.run_normattiva_loop(str(tmp_path / "work"), tmp_path / "cache")
    assert exc.value.code == 143
    assert healthcheck.is_healthy()


def test_run_loop_rejects_non_numeric_legacy_interval(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _configure_git_target(monkeypatch, tmp_path)
    monkeypatch.setenv("RUN_INTERVAL_SECONDS", "mensile")
    with pytest.raises(SystemExit, match="FULL_RUN_INTERVAL_SECONDS"):
        runner.run_normattiva_loop(str(tmp_path / "work"), tmp_path / "cache")


def test_seconds_until_computes_delay_to_next_anchor() -> None:
    # 2026-09-12 10:00:00 locale → anchor 11:00 è tra 3600 secondi.
    now = time.mktime((2026, 9, 12, 10, 0, 0, 0, 0, -1))
    assert runner._seconds_until("11:00", now=now) == 3600
    # Anchor già passato oggi → domani.
    now_late = time.mktime((2026, 9, 12, 12, 0, 0, 0, 0, -1))
    assert 23 * 3600 <= runner._seconds_until("11:00", now=now_late) < 24 * 3600
    # Anchor uguale a "ora" → domani, mai 0.
    now_exact = time.mktime((2026, 9, 12, 11, 0, 0, 0, 0, -1))
    assert 24 * 3600 - 60 <= runner._seconds_until("11:00", now=now_exact) <= 24 * 3600


def test_seconds_until_rejects_malformed_anchor() -> None:
    for bad in ("25:00", "11:60", "1100", "abc:00", "11:5x", ""):
        with pytest.raises(SystemExit, match="RUN_AT"):
            runner._seconds_until(bad, now=0.0)


def test_run_loop_anchors_sleeps_to_run_at(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _configure_git_target(monkeypatch, tmp_path)
    monkeypatch.setenv("RUN_AT", "11:00")
    state = tmp_path / "state" / "last-full-run"
    state.parent.mkdir(parents=True)
    state.write_text(f"{int(time.time()) - 60}\n", encoding="ascii")
    sleeps = _interrupt_on_sleep(monkeypatch)
    monkeypatch.setattr(runner, "upstream_collections_are_cached", lambda cache: True)
    calls: list[str] = []
    monkeypatch.setattr(runner, "run_normattiva_snapshot", lambda root, cache: calls.append(root))
    with pytest.raises(KeyboardInterrupt):
        runner.run_normattiva_loop(str(tmp_path / "work"), tmp_path / "cache")
    assert calls == []
    assert len(sleeps) == 1
    # Il primo sleep arriva al prossimo anchor 11:00: meno di 24h, e non deve
    # mai essere l'intervallo fisso di 86400.
    assert 0 < sleeps[0] <= 3600


def test_run_loop_rejects_malformed_run_at(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _configure_git_target(monkeypatch, tmp_path)
    monkeypatch.setenv("RUN_AT", "ventitre")
    with pytest.raises(SystemExit, match="RUN_AT"):
        runner.run_normattiva_loop(str(tmp_path / "work"), tmp_path / "cache")


@pytest.mark.parametrize("raw", ["monday", "mon,", "", "0,3", "mon,funday"])
def test_run_days_rejects_invalid_days(raw: str) -> None:
    with pytest.raises(SystemExit, match="RUN_DAYS"):
        runner._run_days(raw)


def test_schedule_selects_weekdays_and_rolls_over_week() -> None:
    days = runner._run_days("mon, WED,thu")
    assert days == {0, 2, 3}
    for current, expected in [
        ((2026, 10, 21, 8, 0), (2026, 10, 21, 9, 0)),
        ((2026, 10, 21, 9, 0), (2026, 10, 22, 9, 0)),
        ((2026, 10, 22, 10, 0), (2026, 10, 26, 9, 0)),
        ((2026, 12, 31, 10, 0), (2027, 1, 4, 9, 0)),
    ]:
        now = time.mktime((*current, 0, 0, 0, -1))
        target = time.mktime((*expected, 0, 0, 0, -1))
        assert runner._seconds_until("09:00", now, days) == target - now


def test_schedule_observes_rome_dst(monkeypatch: pytest.MonkeyPatch) -> None:
    previous = os.environ.get("TZ")
    monkeypatch.setenv("TZ", "Europe/Rome")
    time.tzset()
    try:
        for month, day, hours in [(3, 28, 23), (10, 24, 25)]:
            now = time.mktime((2026, month, day, 9, 0, 0, 0, 0, -1))
            assert runner._seconds_until("09:00", now) == hours * 3600
    finally:
        if previous is None:
            monkeypatch.delenv("TZ")
        else:
            monkeypatch.setenv("TZ", previous)
        time.tzset()


def test_default_schedule_waits_before_any_upstream_work(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _configure_git_target(monkeypatch, tmp_path)
    monkeypatch.delenv("RUN_AT")
    monkeypatch.delenv("RUN_DAYS")
    now = time.mktime((2026, 10, 22, 10, 0, 0, 0, 0, -1))
    monkeypatch.setattr(runner.time, "time", lambda: now)
    sleeps = _interrupt_on_sleep(monkeypatch)

    def unexpected(*args: object) -> None:
        pytest.fail("Upstream work started before the scheduled time")

    monkeypatch.setattr(runner, "run_normattiva_snapshot", unexpected)
    monkeypatch.setattr(runner, "_upstream_fresh", unexpected)
    with pytest.raises(KeyboardInterrupt):
        runner.run_normattiva_loop(str(tmp_path / "work"), tmp_path / "cache")
    assert 0 < sleeps[0] <= 3600
    assert (tmp_path / "state" / "heartbeat").is_file()


@pytest.mark.parametrize("fails", [False, True])
def test_scheduled_run_and_retry_wait_for_the_next_slot(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, fails: bool
) -> None:
    _configure_git_target(monkeypatch, tmp_path)
    monkeypatch.setenv("RUN_AT", "09:00")
    monkeypatch.setenv("RUN_DAYS", "mon,wed,thu")
    clock = [time.mktime((2026, 10, 21, 8, 30, 0, 0, 0, -1))]
    monkeypatch.setattr(runner.time, "time", lambda: clock[0])
    monkeypatch.setattr(runner.time, "monotonic", lambda: clock[0])
    calls = []

    def snapshot(root: str, cache: Path) -> None:
        calls.append(time.localtime(clock[0])[:6])
        if len(calls) == 2:
            raise KeyboardInterrupt
        if fails:
            raise RuntimeError("test failure")

    def sleep(seconds: float) -> None:
        assert seconds <= 3600
        clock[0] += seconds

    monkeypatch.setattr(runner.time, "sleep", sleep)
    monkeypatch.setattr(runner, "run_normattiva_snapshot", snapshot)
    monkeypatch.setattr(runner, "_upstream_fresh", lambda cache: False)
    with pytest.raises(KeyboardInterrupt):
        runner.run_normattiva_loop(str(tmp_path / "work"), tmp_path / "cache")
    assert calls == [(2026, 10, 21, 9, 0, 0), (2026, 10, 22, 9, 0, 0)]
    state = tmp_path / "state" / "last-full-run"
    assert state.exists() is not fails


def test_weekdays_require_a_time(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    _configure_git_target(monkeypatch, tmp_path)
    monkeypatch.setenv("RUN_DAYS", "mon")
    with pytest.raises(SystemExit, match="RUN_DAYS requires RUN_AT"):
        runner.run_normattiva_loop(str(tmp_path / "work"), tmp_path / "cache")
@pytest.mark.parametrize("configured", [False, True])
@pytest.mark.parametrize("token", ["", "test-token"])
def test_automatic_hf_publish_is_opt_in(monkeypatch, tmp_path, configured, token):
    _configure_git_target(monkeypatch, tmp_path)
    if configured:
        monkeypatch.setenv("HF_DATASET_REPO", "owner/dataset")
    snapshot = tmp_path / "snapshot"
    events = []

    def extract(root, github, *, download_cache, on_success=None):
        events.append("validated Git snapshot")
        if on_success:
            on_success(snapshot)

    def publish(command, *, env, check, timeout):
        events.append((command, env["HF_TOKEN"], check, timeout))

    def read_token():
        assert configured
        return token

    monkeypatch.setattr(runner, "publish_normattiva_snapshot", extract)
    monkeypatch.setattr(runner, "hf_token", read_token)
    monkeypatch.setattr(runner.subprocess, "run", publish)
    if configured and not token:
        with pytest.raises(SystemExit, match="HF_DATASET_REPO is set without a token"):
            runner.run_normattiva_once(str(tmp_path / "work"), tmp_path / "cache")
        assert events == []
        return
    runner.run_normattiva_once(str(tmp_path / "work"), tmp_path / "cache")
    assert events[0] == "validated Git snapshot"
    if configured:
        command, actual_token, check, timeout = events[1]
        assert command[:4] == [sys.executable, "-m", "italia_corpus", "publish-hf"]
        assert command[5:] == ["--normattiva", str(snapshot), "--repo-id=owner/dataset"]
        assert (actual_token, check, timeout) == (token, True, 3600)
    else:
        assert len(events) == 1


def test_hf_startup_rejects_an_unreadable_token_file_or_missing_hub(monkeypatch, tmp_path):
    _configure_git_target(monkeypatch, tmp_path)
    monkeypatch.setenv("HF_DATASET_REPO", "owner/dataset")
    monkeypatch.delenv("HF_TOKEN", raising=False)
    monkeypatch.setenv("HF_TOKEN_FILE", str(tmp_path / "missing-token"))
    with pytest.raises(SystemExit, match="Cannot read HF_TOKEN_FILE"):
        runner.validate_publish_environment()
    monkeypatch.setenv("HF_TOKEN", "test-token")
    monkeypatch.setitem(sys.modules, "huggingface_hub", None)
    with pytest.raises(SystemExit, match=r"italia-corpus\[hf\]"):
        runner.validate_publish_environment()


def test_failed_hf_upload_does_not_count_as_snapshot_failure(monkeypatch, tmp_path, caplog):
    _configure_git_target(monkeypatch, tmp_path)
    monkeypatch.setenv("HF_DATASET_REPO", "owner/dataset")
    monkeypatch.setattr(runner, "hf_token", lambda: "test-token")

    def extract(root, github, *, download_cache, on_success):
        on_success(tmp_path / "snapshot")

    def failing_upload(command, **kwargs):
        raise subprocess.CalledProcessError(2, command, stderr="sensitive upload details")

    monkeypatch.setattr(runner, "publish_normattiva_snapshot", extract)
    monkeypatch.setattr(runner.subprocess, "run", failing_upload)
    state = healthcheck.state_path(healthcheck.heartbeat_path())
    healthcheck.write_failures(state, 1)
    runner.run_normattiva_once(str(tmp_path / "work"), tmp_path / "cache")
    assert healthcheck.read_failures(state) == 0
    assert "Hugging Face publication failed (CalledProcessError)" in caplog.text
    assert "sensitive upload details" not in caplog.text


@pytest.mark.parametrize("stage_status", ["verified", "absent", "invalid"])
def test_pending_hf_retries_on_unchanged_upstream(monkeypatch, tmp_path, stage_status):
    _configure_git_target(monkeypatch, tmp_path)
    monkeypatch.setenv("HF_DATASET_REPO", "owner/dataset")
    monkeypatch.setenv("CHECK_INTERVAL_SECONDS", "1")
    monkeypatch.setattr(runner, "hf_token", lambda: "test-token")
    commit = "a" * 40
    snapshot = tmp_path / "snapshot"
    (tmp_path / "repo" / ".git").mkdir(parents=True)
    heartbeat = healthcheck.heartbeat_path()
    hf_state = heartbeat.with_name(".hf-state.json")
    stage = heartbeat.parent / "hf-pending" / commit / "stage"
    git_calls = []
    uploads = []
    snapshots = []

    def git(args, cwd, **kwargs):
        git_calls.append((args, cwd))
        return SimpleNamespace(stdout=f"{commit}\n")

    def extract(root, github, *, download_cache, on_success):
        snapshots.append(root)
        on_success(snapshot)

    def upload(command, **kwargs):
        uploads.append(command)
        assert Path(command[4]) == stage
        if len(uploads) == 1:
            if stage_status == "absent":
                (stage.parent / ".hf-stage-interrupted").mkdir(parents=True)
            else:
                stage.mkdir(parents=True)
            raise subprocess.CalledProcessError(2, command)
        if stage_status == "invalid" and len(uploads) == 2:
            assert "--reuse-stage" in command
            raise subprocess.CalledProcessError(runner.INVALID_STAGE_EXIT_CODE, command)
        if stage_status == "verified" and len(uploads) == 2:
            assert "--reuse-stage" in command
            raise subprocess.TimeoutExpired(command, kwargs["timeout"])
        if stage_status != "verified":
            assert "--normattiva" in command
            assert command[6] == git_calls[-1][1]
            stage.mkdir(parents=True)
        else:
            assert "--reuse-stage" in command

    monkeypatch.setattr(runner, "git", git)
    monkeypatch.setattr(runner, "publish_normattiva_snapshot", extract)
    monkeypatch.setattr(runner.subprocess, "run", upload)
    runner.run_normattiva_once(str(tmp_path / "work"), tmp_path / "cache")
    pending = json.loads(hf_state.read_text())
    assert pending == {
        "repo_id": "owner/dataset", "pending_commit": commit, "published_commit": None,
        "staging_dir": str(stage), "last_error": "CalledProcessError",
    }
    assert stage.exists() is (stage_status != "absent")
    assert not (stage.parent / ".hf-stage-interrupted").exists()
    assert healthcheck.read_failures(healthcheck.state_path(heartbeat)) == 0

    clock = [0.0]
    monkeypatch.setattr(runner.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(runner, "_upstream_fresh", lambda cache: True)

    def sleep(delay):
        if len(uploads) > (2 if stage_status == "verified" else 1):
            raise KeyboardInterrupt
        clock[0] += delay

    monkeypatch.setattr(runner.time, "sleep", sleep)
    heartbeat.with_name("last-full-run").write_text(str(int(time.time())), encoding="ascii")
    with pytest.raises(KeyboardInterrupt):
        runner.run_normattiva_loop(str(tmp_path / "work"), tmp_path / "cache")
    assert len(snapshots) == 1
    assert healthcheck.read_failures(healthcheck.state_path(heartbeat)) == 0
    assert healthcheck.is_healthy()
    assert not stage.parent.exists()
    published = json.loads(hf_state.read_text())
    assert published["published_commit"] == commit
    assert published["pending_commit"] is published["staging_dir"] is published["last_error"] is None
    assert git_calls[0][0] == ["rev-parse", "HEAD"]
    if stage_status == "verified":
        assert len(git_calls) == 1
    else:
        assert [args for args, _ in git_calls[1:]] == [
            ["init", "--quiet", "--object-format=sha1"],
            ["fetch", "--depth=1", "--no-tags", "--", os.environ["GIT_TARGET_URL"], commit],
            ["checkout", "--detach", commit],
        ]


def test_gazzetta_archive_loop_sleeps_check_interval_after_complete_run(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    from italia_corpus import gazzetta_archive

    heartbeat = tmp_path / "heartbeat"
    monkeypatch.setenv("HEARTBEAT_FILE", str(heartbeat))
    monkeypatch.delenv("RUNNER_STATE_FILE", raising=False)
    monkeypatch.setenv("GAZZETTA_CHECK_INTERVAL_SECONDS", "120")
    monkeypatch.setenv("GAZZETTA_RETRY_DELAY_SECONDS", "30")
    monkeypatch.setenv("GAZZETTA_RUN_AT", "")
    monkeypatch.setenv("GAZZETTA_RUN_DAYS", "")
    monkeypatch.setenv("GAZZETTA_STOP_AT", "")
    monkeypatch.setenv("GAZZETTA_KINDS", "text")
    monkeypatch.setenv("GAZZETTA_SOURCES", "atto-serie_generale-originario,testuale-regioni")
    monkeypatch.delenv("GAZZETTA_FORCE_IPV4", raising=False)
    monkeypatch.delenv("GAZZETTA_PUBLISH_HF", raising=False)
    monkeypatch.delenv("GAZZETTA_HF_DATASET_REPO", raising=False)

    calls: list[dict[str, object]] = []

    def fake_archive(destination: Path, **kwargs: object) -> dict[str, object]:
        calls.append({"destination": destination, **kwargs})
        on_progress = kwargs["on_progress"]
        assert callable(on_progress)
        on_progress()
        return {"downloaded_this_run": 4, "bounded_or_interrupted": False, "windows": []}

    monkeypatch.setattr(gazzetta_archive, "archive", fake_archive)
    monkeypatch.setattr(runner.time, "monotonic", lambda: 0.0)
    sleeps = _interrupt_on_sleep(monkeypatch)

    with pytest.raises(KeyboardInterrupt):
        runner.run_gazzetta_archive_loop(tmp_path / "acquisition")

    assert len(calls) == 1
    assert calls[0]["kinds"] == ("text",)
    assert calls[0]["source_filter"] == ("atto-serie_generale-originario", "testuale-regioni")
    assert sleeps == [120]
    assert heartbeat.is_file()
    assert healthcheck.read_failures(healthcheck.state_path(heartbeat)) == 0
    assert healthcheck.is_healthy()


def test_gazzetta_archive_loop_retries_after_interrupted_or_failed_run(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    from italia_corpus import gazzetta_archive

    heartbeat = tmp_path / "heartbeat"
    monkeypatch.setenv("HEARTBEAT_FILE", str(heartbeat))
    monkeypatch.delenv("RUNNER_STATE_FILE", raising=False)
    monkeypatch.setenv("GAZZETTA_CHECK_INTERVAL_SECONDS", "3600")
    monkeypatch.setenv("GAZZETTA_RETRY_DELAY_SECONDS", "45")
    monkeypatch.setenv("GAZZETTA_RUN_AT", "")
    monkeypatch.setenv("GAZZETTA_RUN_DAYS", "")
    monkeypatch.setenv("GAZZETTA_STOP_AT", "")
    monkeypatch.delenv("GAZZETTA_KINDS", raising=False)
    monkeypatch.delenv("GAZZETTA_SOURCES", raising=False)
    monkeypatch.delenv("GAZZETTA_FORCE_IPV4", raising=False)
    monkeypatch.delenv("GAZZETTA_PUBLISH_HF", raising=False)
    monkeypatch.delenv("GAZZETTA_HF_DATASET_REPO", raising=False)

    outcomes: list[object] = [
        {"downloaded_this_run": 10, "bounded_or_interrupted": True, "windows": []},
        {"downloaded_this_run": 0, "bounded_or_interrupted": True, "windows": []},
        RuntimeError("upstream timeout"),
    ]
    observed_failures: list[int] = []
    sleeps: list[float] = []

    def fake_archive(destination: Path, **kwargs: object) -> dict[str, object]:
        outcome = outcomes.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        assert isinstance(outcome, dict)
        return outcome

    clock = [0.0]
    monkeypatch.setattr(runner.time, "monotonic", lambda: clock[0])

    def fake_sleep(seconds: float) -> None:
        sleeps.append(seconds)
        observed_failures.append(healthcheck.read_failures(healthcheck.state_path(heartbeat)))
        clock[0] += seconds
        if not outcomes:
            raise KeyboardInterrupt

    monkeypatch.setattr(gazzetta_archive, "archive", fake_archive)
    monkeypatch.setattr(runner.time, "sleep", fake_sleep)

    with pytest.raises(KeyboardInterrupt):
        runner.run_gazzetta_archive_loop(tmp_path / "acquisition")

    assert sleeps == [45, 45, 45]
    assert observed_failures == [0, 1, 2]
    assert not healthcheck.is_healthy()


def test_gazzetta_archive_defaults_to_year_2000_and_supports_opt_in_hf_publish(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
) -> None:
    import sqlite3
    from italia_corpus import cli, gazzetta_archive

    parsed = cli.build_parser().parse_args(["gazzetta", str(tmp_path)])
    assert parsed.since_year == 2000
    assert cli.build_parser().parse_args(["eurlex", str(tmp_path)]).since_year == 1952

    heartbeat = tmp_path / "heartbeat"
    acq = tmp_path / "acquisition"
    acq.mkdir()
    ref = tmp_path / "normattiva-ref"
    (ref / "atti").mkdir(parents=True)
    with sqlite3.connect(acq / "archive.sqlite") as db:
        db.execute("CREATE TABLE acts (url TEXT, status TEXT, record TEXT)")
        rec = {"urn": "urn:gu:sg:2024-01-01;1", "series": "sg", "articles": 1, "xml_sha256": "a" * 64}
        db.execute("INSERT INTO acts VALUES ('https://www.gazzettaufficiale.it/1','complete',?)",
                   (json.dumps(rec),))
        db.commit()

    monkeypatch.setenv("HEARTBEAT_FILE", str(heartbeat))
    monkeypatch.delenv("RUNNER_STATE_FILE", raising=False)
    monkeypatch.setenv("GAZZETTA_CHECK_INTERVAL_SECONDS", "60")
    monkeypatch.setenv("GAZZETTA_RETRY_DELAY_SECONDS", "10")
    monkeypatch.setenv("GAZZETTA_RUN_AT", "")
    monkeypatch.setenv("GAZZETTA_RUN_DAYS", "")
    monkeypatch.setenv("GAZZETTA_STOP_AT", "")
    monkeypatch.setenv("GAZZETTA_SINCE_YEAR", "2005")
    monkeypatch.setenv("GAZZETTA_PUBLISH_HF", "true")
    monkeypatch.setenv("HF_DATASET_REPO", "owner/dataset")
    monkeypatch.setenv("NORMATTIVA_REFERENCE_PATH", str(ref))
    monkeypatch.setattr(runner, "hf_token", lambda: "test-token")

    seen_since: list[int] = []
    uploads: list[list[str]] = []

    def fake_archive(destination: Path, **kwargs: object) -> dict[str, object]:
        seen_since.append(int(kwargs["since_year"]))  # type: ignore[arg-type]
        return {"downloaded_this_run": 0, "bounded_or_interrupted": False, "windows": []}

    def fake_run(command: list[str], **kwargs: object) -> None:
        uploads.append(command)

    monkeypatch.setattr(gazzetta_archive, "archive", fake_archive)
    monkeypatch.setattr(runner.subprocess, "run", fake_run)
    monkeypatch.setattr(runner.time, "monotonic", lambda: 0.0)
    sleeps = _interrupt_on_sleep(monkeypatch)

    with pytest.raises(KeyboardInterrupt):
        runner.run_gazzetta_archive_loop(acq)

    assert seen_since == [2005]
    assert sleeps == [60]
    assert len(uploads) == 1
    assert "--gazzetta" in uploads[0]
    assert "--normattiva-reference" in uploads[0]
    assert str(ref) in uploads[0]
    hf_state = json.loads(heartbeat.with_name(".hf-state.json").read_text())
    assert hf_state["published_watermark"] and hf_state["pending_watermark"] is None

    with pytest.raises(KeyboardInterrupt):
        runner.run_gazzetta_archive_loop(acq)
    assert len(uploads) == 1
    (ref / "normattiva-identities.json").write_text(json.dumps([["1", "2024-01-01", "urn:nir:1"]]))
    with pytest.raises(KeyboardInterrupt):
        runner.run_gazzetta_archive_loop(acq)
    assert len(uploads) == 2


def test_eurlex_archive_loop_handles_backfill_failures_and_opt_in_hf(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
) -> None:
    from italia_corpus import eurlex_archive

    heartbeat = tmp_path / "heartbeat"
    acq = tmp_path / "eurlex"
    acq.mkdir()
    with eurlex_archive._database(acq) as db:
        db.execute(
            "INSERT INTO acts (celex, doc_type, year, target_celex, consolidated_date, status, record, error) "
            "VALUES ('32024R0001','R',2024,'32024R0001',NULL,'complete',?,NULL)",
            (json.dumps({"xml_sha256": "b" * 64}),),
        )
        db.commit()

    monkeypatch.setenv("HEARTBEAT_FILE", str(heartbeat))
    monkeypatch.delenv("RUNNER_STATE_FILE", raising=False)
    monkeypatch.setenv("EURLEX_CHECK_INTERVAL_SECONDS", "300")
    monkeypatch.setenv("EURLEX_RETRY_DELAY_SECONDS", "20")
    monkeypatch.setenv("EURLEX_RUN_AT", "")
    monkeypatch.setenv("EURLEX_RUN_DAYS", "")
    monkeypatch.setenv("EURLEX_STOP_AT", "")
    monkeypatch.setenv("EURLEX_TYPES", "R,L")
    monkeypatch.delenv("EURLEX_INCLUDE_CORRIGENDA", raising=False)
    monkeypatch.delenv("EURLEX_INCLUDE_REPEALED", raising=False)
    monkeypatch.delenv("EURLEX_SINCE_YEAR", raising=False)
    monkeypatch.setenv("EURLEX_PUBLISH_HF", "true")
    monkeypatch.setenv("HF_DATASET_REPO", "owner/dataset")
    monkeypatch.setattr(runner, "hf_token", lambda: "test-token")

    outcomes: list[object] = [
        {"downloaded_this_run": 5, "bounded_or_interrupted": True, "windows": []},
        {"downloaded_this_run": 2, "bounded_or_interrupted": False, "windows": []},
    ]
    calls: list[dict[str, object]] = []
    uploads: list[list[str]] = []
    sleeps: list[float] = []
    clock = [0.0]

    def fake_archive(destination: Path, **kwargs: object) -> dict[str, object]:
        calls.append({"destination": destination, **kwargs})
        outcome = outcomes.pop(0)
        assert isinstance(outcome, dict)
        return outcome

    def fake_sleep(seconds: float) -> None:
        sleeps.append(seconds)
        clock[0] += seconds
        if not outcomes:
            raise KeyboardInterrupt

    monkeypatch.setattr(eurlex_archive, "archive", fake_archive)
    monkeypatch.setattr(runner.subprocess, "run", lambda cmd, **kw: uploads.append(cmd))
    monkeypatch.setattr(runner.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(runner.time, "sleep", fake_sleep)

    with pytest.raises(KeyboardInterrupt):
        runner.run_eurlex_archive_loop(acq)

    assert len(calls) == 2
    assert calls[0]["doc_types"] == ("R", "L")
    assert calls[0]["since_year"] == 1952
    assert sleeps == [20, 300]
    assert len(uploads) == 1
    assert "--eurlex" in uploads[0]
    assert healthcheck.read_failures(healthcheck.state_path(heartbeat)) == 0


@pytest.mark.parametrize("kind", ["gazzetta", "eurlex"])
def test_archive_loops_wait_for_scheduled_slot_when_run_at_is_set(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, kind: str,
) -> None:
    from italia_corpus import eurlex_archive, gazzetta_archive

    prefix = kind.upper()
    heartbeat = tmp_path / "heartbeat"
    monkeypatch.setenv("HEARTBEAT_FILE", str(heartbeat))
    monkeypatch.delenv("RUNNER_STATE_FILE", raising=False)
    monkeypatch.setenv(f"{prefix}_RUN_AT", "09:00")
    monkeypatch.setenv(f"{prefix}_RUN_DAYS", "mon,wed,thu")
    monkeypatch.delenv(f"{prefix}_PUBLISH_HF", raising=False)
    monkeypatch.delenv(f"{prefix}_HF_DATASET_REPO", raising=False)
    now = time.mktime((2026, 12, 12, 14, 0, 0, 0, 0, -1))  # Saturday 14:00
    monkeypatch.setattr(runner.time, "time", lambda: now)
    sleeps = _interrupt_on_sleep(monkeypatch)

    def unexpected(*args: object, **kwargs: object) -> dict[str, object]:
        pytest.fail("Archive started before scheduled RUN_AT slot")

    if kind == "gazzetta":
        monkeypatch.setattr(gazzetta_archive, "archive", unexpected)
        with pytest.raises(KeyboardInterrupt):
            runner.run_gazzetta_archive_loop(tmp_path / "acquisition")
    else:
        monkeypatch.setattr(eurlex_archive, "archive", unexpected)
        with pytest.raises(KeyboardInterrupt):
            runner.run_eurlex_archive_loop(tmp_path / "acquisition")

    assert sleeps == [3600]
    assert heartbeat.is_file()


def test_archive_loop_sleeps_until_next_slot_when_stop_at_cutoff_reached(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
) -> None:
    from italia_corpus import gazzetta_archive

    heartbeat = tmp_path / "heartbeat"
    monkeypatch.setenv("HEARTBEAT_FILE", str(heartbeat))
    monkeypatch.delenv("RUNNER_STATE_FILE", raising=False)
    monkeypatch.setenv("GAZZETTA_CHECK_INTERVAL_SECONDS", "86400")
    monkeypatch.setenv("GAZZETTA_RETRY_DELAY_SECONDS", "900")
    monkeypatch.setenv("GAZZETTA_RUN_AT", "")
    monkeypatch.setenv("GAZZETTA_RUN_DAYS", "")
    monkeypatch.setenv("GAZZETTA_STOP_AT", "17:45")
    monkeypatch.delenv("GAZZETTA_PUBLISH_HF", raising=False)
    monkeypatch.delenv("GAZZETTA_HF_DATASET_REPO", raising=False)

    # 17:40 local -> only 300s left before 17:45; after cutoff hits, must sleep 86400 (next check), not 900.
    wall = [time.mktime((2026, 12, 14, 17, 40, 0, 0, 0, -1))]
    mono = [1000.0]
    monkeypatch.setattr(runner.time, "time", lambda: wall[0])
    monkeypatch.setattr(runner.time, "monotonic", lambda: mono[0])

    seen_deadlines: list[float | None] = []

    def fake_archive(destination: Path, **kwargs: object) -> dict[str, object]:
        deadline = kwargs["deadline_monotonic"]
        seen_deadlines.append(deadline)  # type: ignore[arg-type]
        assert isinstance(deadline, float)
        mono[0] = deadline  # simulate reaching 17:45 cutoff
        return {"downloaded_this_run": 0, "bounded_or_interrupted": True, "windows": []}

    monkeypatch.setattr(gazzetta_archive, "archive", fake_archive)
    sleeps = _interrupt_on_sleep(monkeypatch)
    with pytest.raises(KeyboardInterrupt):
        runner.run_gazzetta_archive_loop(tmp_path / "acquisition")

    assert seen_deadlines == [1300.0]
    assert sleeps == [3600]  # hourly slice of wait_for_next_check (86400s), NOT 900s retry!
    assert healthcheck.read_failures(healthcheck.state_path(heartbeat)) == 0
    assert healthcheck.is_healthy()


def test_normattiva_loop_pauses_cleanly_at_stop_at_deadline(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
) -> None:
    from italia_corpus.normattiva_pipeline import SnapshotDeadlineReached

    _configure_git_target(monkeypatch, tmp_path)
    monkeypatch.setenv("RUN_AT", "09:00")
    monkeypatch.setenv("RUN_DAYS", "mon,thu")
    monkeypatch.setenv("NORMATTIVA_STOP_AT", "18:00")
    monkeypatch.setenv("RETRY_DELAY_SECONDS", "3600")
    wall = [time.mktime((2026, 12, 14, 8, 59, 0, 0, 0, -1))]
    mono = [1000.0]
    monkeypatch.setattr(runner.time, "time", lambda: wall[0])
    monkeypatch.setattr(runner.time, "monotonic", lambda: mono[0])

    seen_deadlines: list[float | None] = []
    sleeps: list[float] = []

    def fake_snapshot(root: str, cache: Path, *, deadline_monotonic: float | None = None) -> None:
        seen_deadlines.append(deadline_monotonic)
        assert deadline_monotonic is not None
        mono[0] = deadline_monotonic
        raise SnapshotDeadlineReached(
            "discovery", completed_collections=5, total_collections=23, saved_checkpoints=5
        )

    def fake_sleep(seconds: float) -> None:
        sleeps.append(seconds)
        wall[0] += seconds
        mono[0] += seconds
        if len(sleeps) >= 2:
            raise KeyboardInterrupt

    monkeypatch.setattr(runner, "run_normattiva_snapshot", fake_snapshot)
    monkeypatch.setattr(runner.time, "sleep", fake_sleep)

    with pytest.raises(KeyboardInterrupt):
        runner.run_normattiva_loop(str(tmp_path / "work"), tmp_path / "cache")

    assert len(seen_deadlines) == 1 and seen_deadlines[0] is not None
    assert sleeps[0] == 60  # initial wait 08:59 -> 09:00
    assert sleeps[1] == 3600  # hourly slice of wait_for_next_check until Thu 09:00
    heartbeat = healthcheck.heartbeat_path()
    assert healthcheck.read_failures(healthcheck.state_path(heartbeat)) == 0
    assert not (tmp_path / "state" / "last-full-run").exists()


def test_archive_hf_publish_is_deferred_past_daily_cutoff(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
) -> None:
    import sqlite3

    heartbeat = tmp_path / "heartbeat"
    acq = tmp_path / "acquisition"
    acq.mkdir()
    with sqlite3.connect(acq / "archive.sqlite") as db:
        db.execute("CREATE TABLE acts (url TEXT, status TEXT, record TEXT)")
        rec = {"urn": "urn:gu:sg:2024-01-01;1", "series": "sg", "articles": 1, "xml_sha256": "a" * 64}
        db.execute(
            "INSERT INTO acts VALUES ('https://www.gazzettaufficiale.it/1','complete',?)",
            (json.dumps(rec),),
        )
        db.commit()

    monkeypatch.setenv("HEARTBEAT_FILE", str(heartbeat))
    monkeypatch.setattr(runner, "hf_token", lambda: "test-token")
    monkeypatch.setattr(runner.time, "monotonic", lambda: 2000.0)
    monkeypatch.setattr(
        runner.subprocess, "run", lambda *a, **kw: pytest.fail("HF upload started past cutoff")
    )

    runner._publish_archive_to_hf(
        acq,
        heartbeat,
        repo_id="owner/dataset",
        config_name="gazzetta",
        source_flag="--gazzetta",
        deadline_monotonic=1900.0,
    )
    hf_state = json.loads(heartbeat.with_name(".hf-state.json").read_text())
    assert hf_state["pending_watermark"] is not None
    assert hf_state["published_watermark"] is None


def test_deadline_monotonic_handles_overnight_windows(monkeypatch: pytest.MonkeyPatch) -> None:
    from datetime import datetime as real_datetime

    def set_now(dt: real_datetime) -> None:
        wall = dt.timestamp()
        monkeypatch.setattr(runner.time, "time", lambda: wall)
        monkeypatch.setattr(runner.time, "monotonic", lambda: 1000.0)

    # Overnight window 20:00 -> 08:00: at 20:05 the deadline is tomorrow 08:00 (+11h55m).
    set_now(real_datetime(2026, 12, 14, 20, 5, 0))
    deadline = runner._deadline_monotonic("08:00", "NORMATTIVA_STOP_AT", run_at="20:00")
    assert deadline is not None
    assert round(deadline - 1000.0) == 11 * 3600 + 55 * 60

    # After midnight at 02:00: deadline is today 08:00 (+6h).
    set_now(real_datetime(2026, 12, 15, 2, 0, 0))
    deadline = runner._deadline_monotonic("08:00", "NORMATTIVA_STOP_AT", run_at="20:00")
    assert deadline is not None
    assert round(deadline - 1000.0) == 6 * 3600

    # Past morning cutoff at 08:05: deadline is in the past (-5m).
    set_now(real_datetime(2026, 12, 15, 8, 5, 0))
    deadline = runner._deadline_monotonic("08:00", "NORMATTIVA_STOP_AT", run_at="20:00")
    assert deadline is not None
    assert round(deadline - 1000.0) == -5 * 60

    # Same-day window 09:00 -> 18:00 stays unchanged.
    set_now(real_datetime(2026, 12, 14, 18, 5, 0))
    deadline = runner._deadline_monotonic("18:00", "NORMATTIVA_STOP_AT", run_at="09:00")
    assert deadline is not None
    assert round(deadline - 1000.0) == -5 * 60


def test_in_run_window_handles_overnight_and_daytime_schedules() -> None:
    from datetime import datetime as real_datetime

    # Overnight 20:00 -> 08:00
    assert runner._in_run_window("20:00", "08:00", None, real_datetime(2026, 12, 18, 20, 0).timestamp())
    assert runner._in_run_window("20:00", "08:00", None, real_datetime(2026, 12, 19, 3, 58).timestamp())
    assert not runner._in_run_window("20:00", "08:00", None, real_datetime(2026, 12, 19, 8, 0).timestamp())
    assert not runner._in_run_window("20:00", "08:00", None, real_datetime(2026, 12, 19, 14, 0).timestamp())
    # Overnight with weekday filter (Friday=4): Saturday 03:58 belongs to Friday's window.
    assert runner._in_run_window("20:00", "08:00", {4}, real_datetime(2026, 12, 19, 3, 58).timestamp())
    assert not runner._in_run_window("20:00", "08:00", {5}, real_datetime(2026, 12, 19, 3, 58).timestamp())
    # Same-day 09:00 -> 18:00
    assert not runner._in_run_window("09:00", "18:00", None, real_datetime(2026, 12, 19, 8, 59).timestamp())
    assert runner._in_run_window("09:00", "18:00", None, real_datetime(2026, 12, 19, 10, 0).timestamp())
    assert not runner._in_run_window("09:00", "18:00", None, real_datetime(2026, 12, 19, 18, 0).timestamp())


def test_normattiva_loop_retries_immediately_inside_active_window_after_failure(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
) -> None:
    from datetime import datetime as real_datetime

    _configure_git_target(monkeypatch, tmp_path)
    monkeypatch.setenv("NORMATTIVA_HISTORY", "1")
    monkeypatch.setenv("RUN_AT", "20:00")
    monkeypatch.setenv("NORMATTIVA_STOP_AT", "08:00")
    cache = tmp_path / "cache"
    (cache / "history").mkdir(parents=True)
    (cache / "history" / "state.json").write_text("{}")

    heartbeat = healthcheck.heartbeat_path()
    state = healthcheck.state_path(heartbeat)
    healthcheck.write_failures(state, 7)

    # Inside 20:00-08:00 window at 03:58: must retry immediately without sleeping first.
    wall = [real_datetime(2026, 12, 19, 3, 58, 0).timestamp()]
    monkeypatch.setattr(runner.time, "time", lambda: wall[0])
    monkeypatch.setattr(runner.time, "monotonic", lambda: 1000.0)
    calls: list[str] = []
    monkeypatch.setattr(
        runner,
        "run_normattiva_snapshot",
        lambda root, _cache, *, deadline_monotonic=None: calls.append(root),
    )
    sleeps = _interrupt_on_sleep(monkeypatch)
    with pytest.raises(KeyboardInterrupt):
        runner.run_normattiva_loop(str(tmp_path / "work"), cache)
    assert calls == [str(tmp_path / "work")]
    assert len(sleeps) == 1
    assert healthcheck.read_failures(state) == 0
    assert healthcheck.is_healthy()

    # Outside window at 14:00: even with prior failures, must wait for 20:00.
    healthcheck.write_failures(state, 3)
    wall[0] = real_datetime(2026, 12, 19, 14, 0, 0).timestamp()
    calls.clear()
    sleeps = _interrupt_on_sleep(monkeypatch)
    with pytest.raises(KeyboardInterrupt):
        runner.run_normattiva_loop(str(tmp_path / "work"), cache)
    assert calls == []
    assert sleeps == [3600]


def test_normattiva_loop_clears_stale_failures_from_previous_container_but_still_retries(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
) -> None:
    from datetime import datetime as real_datetime

    _configure_git_target(monkeypatch, tmp_path)
    monkeypatch.setenv("NORMATTIVA_HISTORY", "1")
    monkeypatch.setenv("RUN_AT", "20:00")
    monkeypatch.setenv("NORMATTIVA_STOP_AT", "08:00")
    cache = tmp_path / "cache"
    (cache / "history").mkdir(parents=True)
    (cache / "history" / "state.json").write_text("{}")

    heartbeat = healthcheck.heartbeat_path()
    state = healthcheck.state_path(heartbeat)
    wall = real_datetime(2026, 12, 19, 4, 15, 0).timestamp()
    monkeypatch.setattr(runner.time, "time", lambda: wall)
    monkeypatch.setattr(runner.time, "monotonic", lambda: 1000.0)

    # New container starts with failures persisted by an older container instance:
    # must still retry immediately, and be healthy while the recovery snapshot runs.
    monkeypatch.setenv("RUNNER_INSTANCE_ID", "old-container")
    healthcheck.write_failures(state, 7)
    monkeypatch.setenv("RUNNER_INSTANCE_ID", "new-container")
    during_run: list[tuple[int, bool]] = []

    def _record_health(_root, _cache, *, deadline_monotonic=None):
        during_run.append((healthcheck.read_failures(state), healthcheck.is_healthy()))

    monkeypatch.setattr(runner, "run_normattiva_snapshot", _record_health)
    _interrupt_on_sleep(monkeypatch)
    with pytest.raises(KeyboardInterrupt):
        runner.run_normattiva_loop(str(tmp_path / "work"), cache)
    assert during_run == [(0, True)]

    # Same container restarting with its own failures must stay unhealthy until success.
    healthcheck.write_failures(state, 2)
    during_run.clear()
    _interrupt_on_sleep(monkeypatch)
    with pytest.raises(KeyboardInterrupt):
        runner.run_normattiva_loop(str(tmp_path / "work"), cache)
    assert during_run == [(2, False)]
    assert healthcheck.read_failures(state) == 0
    assert healthcheck.is_healthy()


def test_run_hf_publish_passes_normattiva_artifacts_when_present(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
) -> None:
    monkeypatch.setenv("HF_TOKEN", "secret-token")
    snap = tmp_path / "snapshot"
    snap.mkdir()
    artifacts = tmp_path / "artifacts"
    artifacts.mkdir()
    for name in ("corpus.parquet", "chunks.parquet", "manifest.json"):
        (artifacts / name).write_text("ok", encoding="utf-8")

    commands: list[list[str]] = []
    monkeypatch.setattr(
        runner.subprocess,
        "run",
        lambda cmd, **kwargs: commands.append(cmd),
    )

    runner._run_hf_publish(tmp_path / "stage", "owner/ds", snap)
    assert "--normattiva-artifacts" in commands[0]
    assert str(artifacts) in commands[0]

    # When artifacts are incomplete, omit --normattiva-artifacts cleanly.
    (artifacts / "chunks.parquet").unlink()
    runner._run_hf_publish(tmp_path / "stage", "owner/ds", snap)
    assert "--normattiva-artifacts" not in commands[1]


def test_normattiva_loop_logs_explicit_source_name(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, caplog: pytest.LogCaptureFixture,
) -> None:
    _configure_git_target(monkeypatch, tmp_path)
    _interrupt_on_sleep(monkeypatch)
    monkeypatch.setattr(runner, "run_normattiva_snapshot", lambda root, cache: None)
    with caplog.at_level("INFO", logger="italia_corpus"):
        with pytest.raises(KeyboardInterrupt):
            runner.run_normattiva_loop(str(tmp_path / "work"), tmp_path / "cache")
    assert "Next Normattiva check at " in caplog.text



def test_gazzetta_watermark_tracks_reference_and_parser(monkeypatch, tmp_path):
    import sqlite3
    from italia_corpus import hf_publish

    with sqlite3.connect(tmp_path / "archive.sqlite") as db:
        db.execute("CREATE TABLE acts (url, status, record)")
        act = {"urn": "urn:gu:1", "series": "sg", "articles": 1, "xml_sha256": "a" * 64}
        db.execute("INSERT INTO acts VALUES ('url', 'complete', ?)", (json.dumps(act),))

    def watermark():
        return runner._archive_hf_watermark(tmp_path, "gazzetta", runner._normattiva_reference_path())

    directory = tmp_path / "reference"
    monkeypatch.setenv("NORMATTIVA_REFERENCE_PATH", str(directory))
    assert runner._normattiva_reference_path() is None
    original = watermark()
    directory.mkdir()
    reference = directory / hf_publish.IDENTITY_FILE
    reference.write_text(json.dumps([["1", "2026-01-01", "urn:nir:1"]]))
    assert runner._normattiva_reference_path() == reference
    reconciled = watermark()
    assert reconciled and original != reconciled
    monkeypatch.setenv("NORMATTIVA_REFERENCE_PATH", str(reference))
    assert watermark() == reconciled
    reference.write_text(json.dumps([["1", "2026-01-01", "urn:nir:2"]]))
    updated = watermark()
    assert updated != reconciled
    monkeypatch.setattr(runner, "__file__", str(tmp_path / "runner.py"))
    for name in ("dataset.py", "gazzetta.py", "hf_publish.py"):
        (tmp_path / name).write_text(name)
    parser = watermark()
    assert parser != updated
    (tmp_path / "dataset.py").write_text("new chunking")
    assert watermark() != parser


def test_eurlex_watermark_tracks_code_modules_and_treaties(monkeypatch, tmp_path):
    from italia_corpus import eurlex_archive

    with eurlex_archive._database(tmp_path) as db:
        db.execute(
            "INSERT INTO acts (celex, doc_type, year, target_celex, consolidated_date, status, record, error) "
            "VALUES ('12016E/TXT','T',2016,'02016E/TXT-20160901',NULL,'complete',?,NULL)",
            (json.dumps({"xml_sha256": "c" * 64}),),
        )
        db.commit()

    monkeypatch.setattr(runner, "__file__", str(tmp_path / "runner.py"))
    for name in ("eurlex_archive.py", "dataset.py", "hf_publish.py"):
        (tmp_path / name).write_text(name)

    initial = runner._archive_hf_watermark(tmp_path, "eurlex")
    assert initial is not None
    assert runner._archive_hf_watermark(tmp_path, "eurlex") == initial

    (tmp_path / "dataset.py").write_text("temporal v3")
    after_dataset = runner._archive_hf_watermark(tmp_path, "eurlex")
    assert after_dataset is not None and after_dataset != initial

    (tmp_path / "eurlex_archive.py").write_text("treaty support")
    after_eurlex = runner._archive_hf_watermark(tmp_path, "eurlex")
    assert after_eurlex is not None and after_eurlex != after_dataset

    (tmp_path / "hf_publish.py").write_text("card update")
    after_publish = runner._archive_hf_watermark(tmp_path, "eurlex")
    assert after_publish is not None and after_publish != after_eurlex


def test_opendata_catalog_fresh_controls_normattiva_short_circuit(monkeypatch, tmp_path):
    from datetime import datetime, timedelta, timezone

    _configure_git_target(monkeypatch, tmp_path)
    cache = tmp_path / "cache"
    status_file = cache / "opendata" / "status.json"

    monkeypatch.delenv("NORMATTIVA_OPENDATA_CATALOG", raising=False)
    assert runner._opendata_catalog_fresh(cache, 3600) is True

    monkeypatch.setenv("NORMATTIVA_OPENDATA_CATALOG", "1")
    assert runner._opendata_catalog_fresh(cache, 3600) is False

    status_file.parent.mkdir(parents=True)
    status_file.write_text(json.dumps({"complete": False, "checked_at": datetime.now(timezone.utc).isoformat()}))
    assert runner._opendata_catalog_fresh(cache, 3600) is False

    stale = (datetime.now(timezone.utc) - timedelta(seconds=7200)).isoformat()
    status_file.write_text(json.dumps({"complete": True, "checked_at": stale}))
    assert runner._opendata_catalog_fresh(cache, 3600) is False

    status_file.write_text(json.dumps({"complete": True, "checked_at": "not-a-timestamp"}))
    assert runner._opendata_catalog_fresh(cache, 3600) is False

    fresh = datetime.now(timezone.utc).isoformat()
    status_file.write_text(json.dumps({"complete": True, "checked_at": fresh}))
    assert runner._opendata_catalog_fresh(cache, 3600) is True

    # Loop does NOT short-circuit when NORMATTIVA_OPENDATA_CATALOG=1 and status is stale.
    monkeypatch.setenv("CHECK_INTERVAL_SECONDS", "3600")
    state = tmp_path / "state" / "last-full-run"
    state.parent.mkdir(parents=True)
    state.write_text(f"{int(time.time()) - 60}\n", encoding="ascii")
    status_file.write_text(json.dumps({"complete": True, "checked_at": stale}))
    monkeypatch.setattr(runner, "upstream_collections_are_cached", lambda _cache: True)
    calls: list[str] = []
    monkeypatch.setattr(runner, "run_normattiva_snapshot", lambda root, _cache: calls.append(root))
    _interrupt_on_sleep(monkeypatch)
    with pytest.raises(KeyboardInterrupt):
        runner.run_normattiva_loop(str(tmp_path / "work"), cache)
    assert calls == [str(tmp_path / "work")]

    # Loop DOES short-circuit once status.json is complete and fresh.
    status_file.write_text(json.dumps({"complete": True, "checked_at": fresh}))
    calls.clear()
    _interrupt_on_sleep(monkeypatch)
    with pytest.raises(KeyboardInterrupt):
        runner.run_normattiva_loop(str(tmp_path / "work"), cache)
    assert calls == []


def test_gazzetta_source_since_years_env_and_cli_parsing(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
) -> None:
    from italia_corpus import cli, gazzetta_archive

    # CLI tracks explicit vs default --since-year while keeping default parsed.since_year == 2000.
    default_args = cli.build_parser().parse_args(["gazzetta", str(tmp_path)])
    assert default_args.since_year == 2000
    assert default_args.since_year_explicit is False
    explicit_args = cli.build_parser().parse_args([
        "gazzetta", str(tmp_path), "--since-year", "2026",
        "--source-since-year", "testuale-regioni=1988",
        "--source-since-year", "atto-serie_generale-originario=1861",
    ])
    assert explicit_args.since_year == 2026
    assert explicit_args.since_year_explicit is True
    assert cli._parse_source_since_years(explicit_args.source_since_year) == {
        "testuale-regioni": 1988,
        "atto-serie_generale-originario": 1861,
    }
    with pytest.raises(ValueError, match="--source-since-year"):
        cli._parse_source_since_years(["testuale-regioni=1860"])

    heartbeat = tmp_path / "heartbeat"
    monkeypatch.setenv("HEARTBEAT_FILE", str(heartbeat))
    monkeypatch.delenv("RUNNER_STATE_FILE", raising=False)
    monkeypatch.setenv("GAZZETTA_CHECK_INTERVAL_SECONDS", "60")
    monkeypatch.setenv("GAZZETTA_RETRY_DELAY_SECONDS", "10")
    monkeypatch.setenv("GAZZETTA_RUN_AT", "")
    monkeypatch.setenv("GAZZETTA_RUN_DAYS", "")
    monkeypatch.setenv("GAZZETTA_STOP_AT", "")
    monkeypatch.delenv("GAZZETTA_SINCE_YEAR", raising=False)
    monkeypatch.setenv(
        "GAZZETTA_SOURCE_SINCE_YEARS",
        "testuale-serie_generale=2000,testuale-corte_costituzionale=1956,"
        "testuale-regioni=1988,atto-serie_generale-originario=1861",
    )
    monkeypatch.delenv("GAZZETTA_PUBLISH_HF", raising=False)
    monkeypatch.delenv("GAZZETTA_HF_DATASET_REPO", raising=False)

    calls: list[dict[str, object]] = []

    def fake_archive(destination: Path, **kwargs: object) -> dict[str, object]:
        calls.append(dict(kwargs))
        return {"downloaded_this_run": 0, "bounded_or_interrupted": False, "windows": []}

    monkeypatch.setattr(gazzetta_archive, "archive", fake_archive)
    monkeypatch.setattr(runner.time, "monotonic", lambda: 0.0)
    _interrupt_on_sleep(monkeypatch)

    with pytest.raises(KeyboardInterrupt):
        runner.run_gazzetta_archive_loop(tmp_path / "acquisition")

    assert len(calls) == 1
    assert calls[0]["since_year"] is None
    assert calls[0]["source_since_years"] == {
        "testuale-serie_generale": 2000,
        "testuale-corte_costituzionale": 1956,
        "testuale-regioni": 1988,
        "atto-serie_generale-originario": 1861,
    }


@pytest.mark.parametrize(
    "bad_value",
    [
        "testuale-regioni",
        "testuale-regioni=1860",
        "testuale-regioni=abc",
        "=1988",
        "testuale-regioni=1988,",
        "bad name=1988",
    ],
)
def test_gazzetta_source_since_years_env_rejects_invalid_values(
    monkeypatch: pytest.MonkeyPatch, bad_value: str,
) -> None:
    monkeypatch.setenv("GAZZETTA_SOURCE_SINCE_YEARS", bad_value)
    with pytest.raises(SystemExit, match="GAZZETTA_SOURCE_SINCE_YEARS"):
        runner._source_since_years_env("GAZZETTA_SOURCE_SINCE_YEARS", minimum=1861)


@pytest.mark.parametrize("bad_year", ["1860", "abc", "-1"])
def test_gazzetta_since_year_env_rejects_invalid_values(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, bad_year: str,
) -> None:
    monkeypatch.setenv("GAZZETTA_SINCE_YEAR", bad_year)
    monkeypatch.delenv("GAZZETTA_PUBLISH_HF", raising=False)
    monkeypatch.delenv("GAZZETTA_HF_DATASET_REPO", raising=False)
    with pytest.raises(SystemExit, match="GAZZETTA_SINCE_YEAR"):
        runner.run_gazzetta_archive_loop(tmp_path / "acquisition")


def test_archive_hf_watermarks_cover_all_configs(tmp_path: Path) -> None:
    import sqlite3

    # EUR-Lex watermark includes extended doc types (e.g. COR, CJ)
    eurlex_dir = tmp_path / "eurlex"
    eurlex_dir.mkdir()
    with sqlite3.connect(eurlex_dir / "archive.sqlite") as db:
        db.execute(
            "CREATE TABLE acts (celex TEXT, doc_type TEXT, target_celex TEXT, status TEXT, record TEXT)"
        )
        db.execute(
            "INSERT INTO acts VALUES ('62025CJ0001', 'CJ', NULL, 'complete', '{\"xml_sha256\":\"abc\"}')"
        )
    wm1 = runner._archive_hf_watermark(eurlex_dir, "eurlex")
    assert wm1 is not None
    with sqlite3.connect(eurlex_dir / "archive.sqlite") as db:
        db.execute(
            "INSERT INTO acts VALUES ('32025R0001R(01)', 'COR', '32025R0001', 'complete', '{\"xml_sha256\":\"def\"}')"
        )
    wm2 = runner._archive_hf_watermark(eurlex_dir, "eurlex")
    assert wm2 is not None and wm2 != wm1

    with sqlite3.connect(eurlex_dir / "archive.sqlite") as db:
        db.execute("UPDATE acts SET record=json_set(record, '$.in_force', 0) WHERE doc_type='COR'")
    assert runner._archive_hf_watermark(eurlex_dir, "eurlex") != wm2

    # Parlamento watermark ignores updated_at churn
    parl_dir = tmp_path / "parlamento"
    parl_dir.mkdir()
    with sqlite3.connect(parl_dir / "archive.sqlite") as db:
        db.execute(
            "CREATE TABLE bills (bill_id TEXT, status TEXT, approved_law_number TEXT, "
            "approved_law_date TEXT, normattiva_urn TEXT, normattiva_in_corpus INT, title TEXT, "
            "updated_at TEXT, presentation_date TEXT)"
        )
        db.execute(
            "CREATE TABLE akn_documents (doc_id TEXT, sha256 TEXT, status TEXT)"
        )
        db.execute("INSERT INTO bills VALUES ('s:19:1', 'In corso', NULL, NULL, NULL, 0, 'DDL', 't1', NULL)")
    pw1 = runner._archive_hf_watermark(parl_dir, "parlamento")
    with sqlite3.connect(parl_dir / "archive.sqlite") as db:
        db.execute("UPDATE bills SET updated_at='t2'")
    assert runner._archive_hf_watermark(parl_dir, "parlamento") == pw1

    with sqlite3.connect(parl_dir / "archive.sqlite") as db:
        db.execute("UPDATE bills SET presentation_date='2023-10-19'")
    assert runner._archive_hf_watermark(parl_dir, "parlamento") != pw1

    # Giurisprudenza, regioni, prassi, lavoro_locali
    for cfg, sql in (
        (
            "giurisprudenza",
            "CREATE TABLE decisions (decision_id TEXT, text_complete INT, format TEXT, ecli TEXT, "
            "title TEXT, text TEXT, dispositivo TEXT, epigrafe TEXT);"
            "INSERT INTO decisions VALUES ('d1', 1, 'json', NULL, 'T', 'body', 'disp', 'epi');",
        ),
        (
            "regioni",
            "CREATE TABLE acts (item_id TEXT, sha256 TEXT, raw_sha256 TEXT, s3_urn TEXT, "
            "vigenza_status TEXT, text_complete INT, status TEXT);"
            "INSERT INTO acts VALUES ('r1', 's1', 'rs1', NULL, 'vigente', 1, 'complete');",
        ),
        (
            "prassi",
            "CREATE TABLE records (record_id TEXT, title TEXT, published_date TEXT, format TEXT, "
            "text_complete INT, official_url TEXT, text TEXT);"
            "INSERT INTO records VALUES ('p1', 'T', '2026-01-01', 'html', 1, 'https://example.it', 'ok');",
        ),
        (
            "lavoro_locali",
            "CREATE TABLE contracts (contract_id TEXT, codice_ccnl TEXT, title TEXT, stipula_date TEXT, "
            "decorrenza_date TEXT, scadenza_date TEXT, pubblicazione_date TEXT, official_url TEXT);"
            "CREATE TABLE local_entities (entity_record_id TEXT, entity_name TEXT, role TEXT, person_name TEXT, effective_date TEXT);"
            "CREATE TABLE statutes (statute_id TEXT, entity_name TEXT, delibera_year INT, pdf_url TEXT);"
            "INSERT INTO contracts VALUES ('c1', 'A01', 'CCNL', NULL, NULL, '2027-01-01', NULL, 'https://example.it');",
        ),
    ):
        d = tmp_path / cfg
        d.mkdir()
        with sqlite3.connect(d / "archive.sqlite") as db:
            db.executescript(sql)
        assert runner._archive_hf_watermark(d, cfg) is not None


def test_run_archive_loop_publishes_and_sleeps(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setenv("HEARTBEAT_FILE", str(tmp_path / ".heartbeat"))
    monkeypatch.setenv("TESTARCH_RUN_AT", "")
    monkeypatch.setenv("TESTARCH_PUBLISH_HF", "false")
    monkeypatch.delenv("TESTARCH_HF_DATASET_REPO", raising=False)
    published: list[str] = []
    monkeypatch.setattr(
        runner, "_publish_archive_to_hf",
        lambda *args, **kwargs: published.append(str(kwargs["config_name"])),
    )
    _interrupt_on_sleep(monkeypatch)
    with pytest.raises(KeyboardInterrupt):
        runner.run_archive_loop(
            tmp_path / "acquisition",
            config_name="prassi",
            source_flag="--prassi",
            env_prefix="TESTARCH",
            run_once=lambda _ref, _dl: {"acquired_this_run": {"agcm-rss": 3}, "errors": []},
        )
    assert published == ["prassi"]

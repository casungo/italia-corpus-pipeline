from __future__ import annotations

import os
import signal
import subprocess
import sys
import time
from pathlib import Path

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
    monkeypatch.delenv("ALERT_WEBHOOK_URL", raising=False)
    monkeypatch.delenv("HF_DATASET_REPO", raising=False)
    monkeypatch.delenv("RUN_INTERVAL_SECONDS", raising=False)
    monkeypatch.delenv("FULL_RUN_INTERVAL_SECONDS", raising=False)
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
        runner, "run_full_snapshot", lambda root, cache: calls.append((root, cache))
    )
    root = tmp_path / "nested" / "work"
    cache = tmp_path / "nested" / "cache"
    runner.run_once(str(root), cache)
    assert root.is_dir() and cache.is_dir()
    assert calls == [(str(root), cache)]


def test_run_loop_records_state_and_sleeps_after_snapshot(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _configure_git_target(monkeypatch, tmp_path)
    sleeps = _interrupt_on_sleep(monkeypatch)
    calls: list[str] = []
    monkeypatch.setattr(runner, "run_full_snapshot", lambda root, cache: calls.append(root))
    root = tmp_path / "work"
    with pytest.raises(KeyboardInterrupt):
        runner.run_loop(str(root), tmp_path / "cache")
    assert calls == [str(root)]
    assert sleeps == [86400]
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
    monkeypatch.setattr(runner, "run_full_snapshot", lambda root, cache: calls.append(root))
    with pytest.raises(KeyboardInterrupt):
        runner.run_loop(str(tmp_path / "work"), tmp_path / "cache")
    assert calls == []
    assert sleeps == [86400]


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
    monkeypatch.setattr(runner, "run_full_snapshot", lambda root, cache: calls.append(root))
    with pytest.raises(KeyboardInterrupt):
        runner.run_loop(str(tmp_path / "work"), tmp_path / "cache")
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
    monkeypatch.setattr(runner, "run_full_snapshot", lambda root, cache: calls.append(root))
    with pytest.raises(KeyboardInterrupt):
        runner.run_loop(str(tmp_path / "work"), tmp_path / "cache")
    assert calls == [str(tmp_path / "work")]


def test_run_loop_retries_after_failure(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _configure_git_target(monkeypatch, tmp_path)
    sleeps = _interrupt_on_sleep(monkeypatch)

    def failing_snapshot(root: str, cache: Path) -> None:
        raise RuntimeError("boom")

    monkeypatch.setattr(runner, "run_full_snapshot", failing_snapshot)
    heartbeat = tmp_path / "state" / "heartbeat"
    with pytest.raises(KeyboardInterrupt):
        runner.run_loop(str(tmp_path / "work"), tmp_path / "cache")
    assert sleeps == [3600]
    assert heartbeat.is_file()
    assert healthcheck.read_failures(healthcheck.state_path(heartbeat)) == 1


def test_snapshot_failures_survive_restarts_and_reset_on_success(monkeypatch, tmp_path):
    _configure_git_target(monkeypatch, tmp_path)
    events = []
    monkeypatch.setattr(runner, "send_alert", lambda *args, **kw: events.append((args, kw)))

    def failing_snapshot(root, cache):
        raise QualityGateError("coverage decreased")

    monkeypatch.setattr(runner, "run_full_snapshot", failing_snapshot)
    for expected in [1, 2]:
        with pytest.raises(QualityGateError):
            runner.run_once(str(tmp_path / "work"), tmp_path / "cache")
        path = healthcheck.state_path(healthcheck.heartbeat_path())
        assert healthcheck.read_failures(path) == expected
        assert healthcheck.is_healthy() is (expected == 1)
    assert [call[0][0] for call in events] == ["snapshot_gate_failed"] * 2
    assert events[-1][1]["details"]["consecutive_failures"] == 2

    monkeypatch.setattr(runner, "run_full_snapshot", lambda root, cache: None)
    runner.run_once(str(tmp_path / "work"), tmp_path / "cache")
    assert healthcheck.read_failures(path) == 0
    assert healthcheck.is_healthy()


def test_abnormal_stop_alert_preserves_exit_code(monkeypatch, tmp_path):
    _configure_git_target(monkeypatch, tmp_path)
    monkeypatch.setenv("RUN_AT", "broken")
    events = []
    monkeypatch.setattr(runner, "send_alert", lambda *args: events.append(args))
    with pytest.raises(SystemExit, match="RUN_AT"):
        runner.run_loop(str(tmp_path / "work"), tmp_path / "cache")
    assert [call[0] for call in events] == ["runner_abnormal_stop"]


def test_orderly_shutdown_does_not_alert(monkeypatch, tmp_path):
    _configure_git_target(monkeypatch, tmp_path)

    def stop(*args):
        raise SystemExit(143)

    monkeypatch.setattr(runner, "run_full_snapshot", stop)
    monkeypatch.setattr(runner, "send_alert", lambda *args: pytest.fail("Unexpected alert"))
    with pytest.raises(SystemExit) as exc:
        runner.run_loop(str(tmp_path / "work"), tmp_path / "cache")
    assert exc.value.code == 143
    assert healthcheck.is_healthy()


def test_run_loop_rejects_non_numeric_legacy_interval(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _configure_git_target(monkeypatch, tmp_path)
    monkeypatch.setenv("RUN_INTERVAL_SECONDS", "mensile")
    with pytest.raises(SystemExit, match="FULL_RUN_INTERVAL_SECONDS"):
        runner.run_loop(str(tmp_path / "work"), tmp_path / "cache")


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
    monkeypatch.setattr(runner, "run_full_snapshot", lambda root, cache: calls.append(root))
    with pytest.raises(KeyboardInterrupt):
        runner.run_loop(str(tmp_path / "work"), tmp_path / "cache")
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
        runner.run_loop(str(tmp_path / "work"), tmp_path / "cache")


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

    monkeypatch.setattr(runner, "run_full_snapshot", unexpected)
    monkeypatch.setattr(runner, "_upstream_fresh", unexpected)
    with pytest.raises(KeyboardInterrupt):
        runner.run_loop(str(tmp_path / "work"), tmp_path / "cache")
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
    monkeypatch.setattr(runner, "run_full_snapshot", snapshot)
    monkeypatch.setattr(runner, "_upstream_fresh", lambda cache: False)
    with pytest.raises(KeyboardInterrupt):
        runner.run_loop(str(tmp_path / "work"), tmp_path / "cache")
    assert calls == [(2026, 10, 21, 9, 0, 0), (2026, 10, 22, 9, 0, 0)]
    state = tmp_path / "state" / "last-full-run"
    assert state.exists() is not fails


def test_weekdays_require_a_time(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    _configure_git_target(monkeypatch, tmp_path)
    monkeypatch.setenv("RUN_DAYS", "mon")
    with pytest.raises(SystemExit, match="RUN_DAYS requires RUN_AT"):
        runner.run_loop(str(tmp_path / "work"), tmp_path / "cache")
@pytest.mark.parametrize("configured", [False, True])
@pytest.mark.parametrize("token", ["", "test-token"])
def test_automatic_hf_publish_is_opt_in(monkeypatch, tmp_path, configured, token, caplog):
    _configure_git_target(monkeypatch, tmp_path)
    if configured:
        monkeypatch.setenv("HF_DATASET_REPO", "owner/dataset")
    snapshot = tmp_path / "snapshot"
    events = []

    def extract(root, github, *, download_cache, on_success=None):
        events.append("validated Git snapshot")
        if on_success:
            on_success(snapshot)

    def publish(command, *, env, check):
        events.append((command, env["HF_TOKEN"], check))

    def read_token():
        assert configured
        return token

    monkeypatch.setattr(runner, "extract_and_push", extract)
    monkeypatch.setattr(runner, "hf_token", read_token)
    monkeypatch.setattr(runner.subprocess, "run", publish)
    runner.run_once(str(tmp_path / "work"), tmp_path / "cache")
    expected = ["validated Git snapshot"]
    if configured and token:
        expected.append((
            [sys.executable, "-m", "italia_corpus", "publish-hf", str(tmp_path / "hugging-face"),
             "--snapshot", str(snapshot), "--repo-id=owner/dataset"],
            token, True,
        ))
    assert events == expected
    assert ("HF_DATASET_REPO is set without" in caplog.text) is (configured and not token)


def test_failed_hf_upload_does_not_count_as_snapshot_failure(monkeypatch, tmp_path, caplog):
    _configure_git_target(monkeypatch, tmp_path)
    monkeypatch.setenv("HF_DATASET_REPO", "owner/dataset")
    monkeypatch.setattr(runner, "hf_token", lambda: "test-token")

    def extract(root, github, *, download_cache, on_success):
        on_success(tmp_path / "snapshot")

    def failing_upload(command, **kwargs):
        raise subprocess.CalledProcessError(2, command, stderr="sensitive upload details")

    monkeypatch.setattr(runner, "extract_and_push", extract)
    monkeypatch.setattr(runner.subprocess, "run", failing_upload)
    state = healthcheck.state_path(healthcheck.heartbeat_path())
    healthcheck.write_failures(state, 1)
    runner.run_once(str(tmp_path / "work"), tmp_path / "cache")
    assert healthcheck.read_failures(state) == 0
    assert "Hugging Face publication failed (CalledProcessError)" in caplog.text
    assert "sensitive upload details" not in caplog.text

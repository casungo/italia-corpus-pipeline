import os
import subprocess
import sys
import time

import pytest

from italia_corpus import healthcheck


@pytest.fixture
def heartbeat(monkeypatch, tmp_path):
    path = tmp_path / "heartbeat"
    monkeypatch.setenv("HEARTBEAT_FILE", str(path))
    monkeypatch.delenv("RUNNER_STATE_FILE", raising=False)
    monkeypatch.delenv("MAX_CONSECUTIVE_FAILURES", raising=False)
    return path


def test_heartbeat_must_exist_and_age_must_be_within_three_days(heartbeat, monkeypatch):
    now = int(time.time())
    monkeypatch.setattr(healthcheck.time, "time", lambda: now)
    assert not healthcheck.is_healthy()
    heartbeat.mkdir()
    assert not healthcheck.is_healthy()
    heartbeat.rmdir()
    heartbeat.touch()
    os.utime(heartbeat, (now, now - 3 * 86400))
    assert healthcheck.is_healthy()
    os.utime(heartbeat, (now, now - 3 * 86400 - 1))
    assert not healthcheck.is_healthy()


def test_healthcheck_exit_status_and_threshold(heartbeat, monkeypatch, tmp_path):
    heartbeat.touch()
    path = tmp_path / "custom" / "state.json"
    monkeypatch.setenv("RUNNER_STATE_FILE", str(path))
    command = [sys.executable, "-m", "italia_corpus.healthcheck"]
    healthcheck.write_failures(path, 1)
    assert subprocess.run(command, check=False).returncode == 0
    healthcheck.write_failures(path, 2)
    assert subprocess.run(command, check=False).returncode == 1
    monkeypatch.setenv("MAX_CONSECUTIVE_FAILURES", "3")
    assert subprocess.run(command, check=False).returncode == 0
    monkeypatch.setenv("MAX_CONSECUTIVE_FAILURES", "broken")
    assert not healthcheck.is_healthy()


@pytest.mark.parametrize("state", ["{", "[]", "{}", '{"consecutive_failures":true}',
                                   '{"consecutive_failures":-1}'])
def test_invalid_state_is_unhealthy(heartbeat, state):
    heartbeat.touch()
    healthcheck.state_path(heartbeat).write_text(state)
    assert not healthcheck.is_healthy()


def test_reset_stale_failures_clears_previous_or_legacy_instance_only(heartbeat, monkeypatch):
    state = healthcheck.state_path(heartbeat)
    heartbeat.touch()
    monkeypatch.setenv("RUNNER_INSTANCE_ID", "container-b")

    # Legacy state without instance_id is treated as belonging to a previous container.
    state.write_text('{"consecutive_failures": 7}', encoding="utf-8")
    assert healthcheck.reset_stale_failures(state) == 7
    assert healthcheck.read_failures(state) == 0
    assert healthcheck.is_healthy()

    # Failures from a different container instance are cleared on startup.
    monkeypatch.setenv("RUNNER_INSTANCE_ID", "container-a")
    healthcheck.write_failures(state, 3)
    monkeypatch.setenv("RUNNER_INSTANCE_ID", "container-b")
    assert healthcheck.reset_stale_failures(state) == 3
    assert healthcheck.read_failures(state) == 0
    assert healthcheck.is_healthy()

    # Failures from the same container instance must remain until a run succeeds.
    healthcheck.write_failures(state, 2)
    assert healthcheck.reset_stale_failures(state) == 0
    assert healthcheck.read_failures(state) == 2
    assert not healthcheck.is_healthy()

    # Corrupt state still fails closed instead of being silently overwritten.
    state.write_text("{", encoding="utf-8")
    with pytest.raises(ValueError):
        healthcheck.reset_stale_failures(state)

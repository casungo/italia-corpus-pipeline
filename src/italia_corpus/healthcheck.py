"""Persistent runner health and the container healthcheck entry point."""

import json
import os
import socket
import stat
import time
from pathlib import Path
from tempfile import NamedTemporaryFile

DEFAULT_HEARTBEAT_FILE = "/data/.heartbeat"
MAX_HEARTBEAT_AGE = 3 * 86400


def current_instance_id() -> str:
    return os.getenv("RUNNER_INSTANCE_ID", "").strip() or socket.gethostname()


def heartbeat_path() -> Path:
    return Path(os.getenv("HEARTBEAT_FILE") or DEFAULT_HEARTBEAT_FILE)


def state_path(heartbeat: Path) -> Path:
    return Path(os.getenv("RUNNER_STATE_FILE") or heartbeat.with_name(".runner-state.json"))


def _read_state(path: Path) -> dict[str, object] | None:
    try:
        state = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return None
    if not isinstance(state, dict):
        raise ValueError("Invalid consecutive_failures in runner state")
    count = state.get("consecutive_failures")
    if type(count) is not int or count < 0:
        raise ValueError("Invalid consecutive_failures in runner state")
    return state


def read_failures(path: Path) -> int:
    state = _read_state(path)
    if state is None:
        return 0
    count = state["consecutive_failures"]
    assert isinstance(count, int)
    return count


def write_failures(path: Path, count: int) -> None:
    write_runner_state(
        path,
        {
            "consecutive_failures": count,
            "instance_id": current_instance_id(),
        },
    )


def reset_stale_failures(path: Path) -> int:
    """Clear persisted failures recorded by a previous container instance."""
    state = _read_state(path)
    if state is None:
        return 0
    count = state["consecutive_failures"]
    assert isinstance(count, int)
    if count <= 0:
        return 0
    saved_instance = state.get("instance_id")
    if isinstance(saved_instance, str) and saved_instance == current_instance_id():
        return 0
    write_failures(path, 0)
    return count


def write_runner_state(path: Path, state: dict[str, object]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(dir=path.parent, mode="w", encoding="utf-8", delete=False) as stream:
        temporary = Path(stream.name)
        try:
            json.dump(state, stream)
            stream.close()
            temporary.replace(path)
        finally:
            temporary.unlink(missing_ok=True)


def is_healthy() -> bool:
    heartbeat = heartbeat_path()
    try:
        threshold = int(os.getenv("MAX_CONSECUTIVE_FAILURES", "").strip() or "2")
        info = heartbeat.stat()
        return (
            stat.S_ISREG(info.st_mode)
            and time.time() - info.st_mtime <= MAX_HEARTBEAT_AGE
            and read_failures(state_path(heartbeat)) < threshold
        )
    except (OSError, ValueError):
        return False


if __name__ == "__main__":
    raise SystemExit(0 if is_healthy() else 1)

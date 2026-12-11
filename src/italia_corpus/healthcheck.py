"""Persistent runner health and the container healthcheck entry point."""

import json
import os
import stat
import time
from pathlib import Path
from tempfile import NamedTemporaryFile

DEFAULT_HEARTBEAT_FILE = "/data/.heartbeat"
MAX_HEARTBEAT_AGE = 3 * 86400


def heartbeat_path() -> Path:
    return Path(os.getenv("HEARTBEAT_FILE") or DEFAULT_HEARTBEAT_FILE)


def state_path(heartbeat: Path) -> Path:
    return Path(os.getenv("RUNNER_STATE_FILE") or heartbeat.with_name(".runner-state.json"))


def read_failures(path: Path) -> int:
    try:
        state = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return 0
    count = state.get("consecutive_failures") if isinstance(state, dict) else None
    if type(count) is not int or count < 0:
        raise ValueError("Invalid consecutive_failures in runner state")
    return count


def write_failures(path: Path, count: int) -> None:
    write_runner_state(path, {"consecutive_failures": count})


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

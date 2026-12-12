"""Disk checks shared by the Gazzetta and EUR-Lex archives."""

import hashlib
import stat
from pathlib import Path


def matches_archive_size(path: Path, size: int | None) -> bool:
    """Older records only attest the presence of the file until the next checksum audit."""
    try:
        info = path.stat()
    except (FileNotFoundError, NotADirectoryError):
        return False
    return stat.S_ISREG(info.st_mode) and (size is None or info.st_size == size)


def archive_sha256(
    destination: Path, relative: str | None, buffer: memoryview | None = None,
) -> str | None:
    if not relative or not (path := destination / relative).is_file():
        return None
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()

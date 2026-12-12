"""Small, non-persistent Git subprocess wrapper."""

from __future__ import annotations

import base64
import json
import os
import re
import shutil
import subprocess
from datetime import date
from itertools import groupby
from pathlib import Path
from tempfile import TemporaryDirectory

from .config import logger
from .github_client import primary_token
from .law_history import ActRevision
from .snapshot import QualityGateError, sha256_file


def redact(text: str) -> str:
    token = primary_token()
    return text.replace(token, "***") if token else text


def git(
    args: list[str], cwd: str, check: bool = True, github_auth: bool = False,
    auth_token: str = "", auth_username: str = "x-access-token",
    *, stdin: str | None = None, extra_env: dict[str, str] | None = None,
) -> subprocess.CompletedProcess:
    env = os.environ.copy()
    env.update(extra_env or {})
    if github_auth and (token := primary_token()):
        credential = base64.b64encode(f"x-access-token:{token}".encode()).decode()
        env.update({
            "GIT_CONFIG_COUNT": "1",
            "GIT_CONFIG_KEY_0": "http.https://github.com/.extraheader",
            "GIT_CONFIG_VALUE_0": f"Authorization: Basic {credential}",
        })
    elif auth_token:
        credential = base64.b64encode(f"{auth_username}:{auth_token}".encode()).decode()
        env.update({
            "GIT_CONFIG_COUNT": "1",
            "GIT_CONFIG_KEY_0": "http.extraheader",
            "GIT_CONFIG_VALUE_0": f"Authorization: Basic {credential}",
        })
    logger.debug("git %s (cwd=%s)", redact(" ".join(args)), cwd)
    result = subprocess.run(["git", *args], cwd=cwd, capture_output=True, text=True, env=env, input=stdin)
    if check and result.returncode:
        raise RuntimeError(f"git {redact(' '.join(args))} failed: {redact(result.stderr)}")
    return result


def _manifest_hashes(root: Path) -> dict[str, str]:
    try:
        files = json.loads((root / "manifest.json").read_text(encoding="utf-8")).get("files")
        return files if isinstance(files, dict) else {}
    except (OSError, ValueError, AttributeError):
        return {}


def _sync_acts(snapshot: Path, clone: Path) -> None:
    source = snapshot / "atti"
    target = clone / "atti"
    if target.is_symlink() or target.is_file():
        target.unlink()
    if not source.is_dir():
        if target.is_dir():
            shutil.rmtree(target)
        return
    target.mkdir(exist_ok=True)
    before, after = _manifest_hashes(clone), _manifest_hashes(snapshot)
    dirty: set[str] = set()
    if before and after:
        status = git(["diff", "HEAD", "--name-only", "-z", "--", "atti/"], str(clone))
        dirty.update(status.stdout.split("\0"))

    for directory, _, filenames in target.walk(top_down=False):
        relative_dir = directory.relative_to(clone)
        for name in filenames:
            path = directory / name
            if path.is_symlink() or not (snapshot / relative_dir / name).is_file():
                path.unlink()
        if directory != target and not (snapshot / relative_dir).is_dir():
            directory.rmdir()

    for path in sorted(source.rglob("*")):
        relative = path.relative_to(snapshot)
        destination = clone / relative
        if path.is_dir():
            destination.mkdir(exist_ok=True)
            continue
        if destination.is_file():
            name = relative.as_posix()
            if name in before and name in after and name not in dirty:
                unchanged = before[name] == after[name]
            else:
                unchanged = sha256_file(path) == sha256_file(destination)
            if unchanged:
                continue
        shutil.copy2(path, destination)


def _only_markdown_link_changes(clone: Path) -> bool:
    diff = git([
        "diff", "--cached", "--diff-filter=M", "--raw", "--no-abbrev", "-z", "--", "*.md",
    ], str(clone)).stdout
    if not diff:
        return False

    link = re.compile(r"\]\([^)]+\)")
    records = iter(diff.removesuffix("\0").split("\0"))
    with subprocess.Popen(
        ["git", "cat-file", "--batch"], cwd=clone,
        stdin=subprocess.PIPE, stdout=subprocess.PIPE,
    ) as process:
        assert process.stdin is not None and process.stdout is not None
        for metadata, relative in zip(records, records, strict=True):
            old_hash = metadata.split()[2]
            process.stdin.write(old_hash.encode("ascii") + b"\n")
            process.stdin.flush()
            header = process.stdout.readline().split()
            if len(header) != 3 or header[1] != b"blob":
                raise RuntimeError(f"cannot read the previous Markdown blob for {relative}")
            size = int(header[2])
            old_bytes = process.stdout.read(size)
            if len(old_bytes) != size or process.stdout.read(1) != b"\n":
                raise RuntimeError(f"incomplete Markdown blob for {relative}")
            old = old_bytes.decode("utf-8", errors="replace").replace("\r\n", "\n").replace("\r", "\n")
            new = (clone / relative).read_text(encoding="utf-8", errors="replace")
            if link.sub("](LINK)", old) != link.sub("](LINK)", new):
                return False
    return True


def _commit_revisions(
    cwd: str, parent: str, revisions: list[ActRevision], index: str,
) -> str:
    """Build intermediate trees without touching the validated snapshot index."""
    env = {"GIT_INDEX_FILE": index}
    git(["read-tree", parent], cwd, extra_env=env)
    for when, group in groupby(revisions, key=lambda revision: revision.when):
        entries = []
        descriptions = []
        for revision in group:
            blob = git(["hash-object", "-w", "--stdin"], cwd, stdin=revision.markdown).stdout.strip()
            entries.append(f"100644 {blob}\t{revision.path}\0")
            descriptions.append(f"{revision.stamp} {revision.event} {revision.urn}")
        git(["update-index", "-z", "--index-info"], cwd, stdin="".join(entries), extra_env=env)
        tree = git(["write-tree"], cwd, extra_env=env).stdout.strip()
        title = descriptions[0] if len(entries) == 1 else f"{when.date()} · {len(entries)} atti"
        message = f"atti: {title}"
        if len(entries) > 1:
            message += "\n\n" + "\n".join(descriptions)
        dates = {"GIT_AUTHOR_DATE": when.isoformat(), "GIT_COMMITTER_DATE": when.isoformat()}
        parent = git(["commit-tree", tree, "-p", parent], cwd, stdin=message + "\n",
                     extra_env=dates).stdout.strip()
    return parent


def stage_snapshot(
    snapshot: Path, clone_dir: Path, collection_dirs: list[str],
    revisions: list[ActRevision] | None = None,
) -> tuple[str, str] | None:
    """Stage dated revisions and tag only the complete validated snapshot."""
    previous_sha = git(["rev-parse", "HEAD"], str(clone_dir)).stdout.strip()
    source_paths = [
        "delta.json", "SOURCE_CONDITIONS.md", "originals", "source-aliases.json",
        "gazzetta-provenance.json",
    ]
    _sync_acts(snapshot, clone_dir)
    for name in [
        "collections", "manifest.json", "urn-index.json",
        *(name for name in collection_dirs if name != "atti"),
        *(name for name in source_paths if (snapshot / name).exists()),
    ]:
        target = clone_dir / name
        if target.is_symlink() or target.is_file():
            target.unlink()
        elif target.is_dir():
            shutil.rmtree(target)
    for source in sorted(snapshot.iterdir()):
        if source.name == "atti":
            continue
        target = clone_dir / source.name
        if source.is_dir():
            shutil.copytree(source, target)
        else:
            shutil.copy2(source, target)
    readme = clone_dir / "README.md"
    if readme.is_file() and (clone_dir / "SOURCE_CONDITIONS.md").is_file():
        text = readme.read_text(encoding="utf-8")
        updated = text.replace("[Data: Public Domain](https://www.normattiva.it)",
                               "[Data: condizioni delle fonti](SOURCE_CONDITIONS.md)")
        if updated != text:
            readme.write_text(updated, encoding="utf-8")
    git(["add", "-A"], str(clone_dir))
    status = git(["status", "--porcelain"], str(clone_dir), check=False)
    if not status.stdout.strip():
        return None
    if _only_markdown_link_changes(clone_dir):
        raise QualityGateError("refusing a snapshot made only of Markdown link-target changes")
    tag = f"snapshot-{date.today().isoformat()}"
    cwd = str(clone_dir)
    message = f"snapshot: {date.today().isoformat()}"
    if revisions:
        tree = git(["write-tree"], cwd).stdout.strip()
        with TemporaryDirectory() as directory:
            parent = _commit_revisions(cwd, previous_sha, revisions, str(Path(directory) / "index"))
        commit = git(["commit-tree", tree, "-p", parent, "-m", message], cwd).stdout.strip()
        git(["update-ref", "HEAD", commit, previous_sha], cwd)
    else:
        git(["commit", "-m", message], cwd)
    git(["tag", "-a", tag, "-m", tag], str(clone_dir))
    return tag, previous_sha


def push_snapshot(
    clone_dir: Path, branch: str, tag: str, *, github_auth: bool = True,
    auth_token: str = "", auth_username: str = "x-access-token",
) -> None:
    git(
        ["push", "--atomic", "origin", f"HEAD:{branch}", tag], str(clone_dir),
        github_auth=github_auth, auth_token=auth_token, auth_username=auth_username,
    )


def rollback_snapshot(clone_dir: Path, branch: str, tag: str, previous_sha: str) -> None:
    """Best-effort rollback if publishing the release fails after the Git push."""
    cwd = str(clone_dir)
    tree = git(["rev-parse", f"{previous_sha}^{{tree}}"], cwd).stdout.strip()
    restore = git(["commit-tree", tree, "-p", "HEAD", "-m", f"rollback: {tag}"], cwd).stdout.strip()
    git(["push", "--atomic", "origin", f"{restore}:refs/heads/{branch}", ":refs/tags/" + tag],
        cwd, github_auth=True)


def sync_collection_to_clone(*args, **kwargs) -> None:
    raise RuntimeError("per-collection publication was removed; publish one validated snapshot")

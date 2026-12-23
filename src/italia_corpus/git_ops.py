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
from uuid import uuid4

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


def _link_or_copy(source: Path, destination: Path) -> None:
    """Hardlink when on the same filesystem, falling back to copy2."""
    if destination.exists() or destination.is_symlink():
        destination.unlink()
    try:
        os.link(source, destination)
    except OSError:
        shutil.copy2(source, destination)


def _sync_dir(
    source_dir: Path,
    target_dir: Path,
    rel_prefix: str,
    before: dict[str, str],
    after: dict[str, str],
    dirty: set[str],
) -> None:
    source_entries: dict[str, os.DirEntry[str]] = {}
    with os.scandir(source_dir) as it:
        for entry in it:
            source_entries[entry.name] = entry

    target_entries: dict[str, os.DirEntry[str]] = {}
    with os.scandir(target_dir) as it:
        for entry in it:
            target_entries[entry.name] = entry

    # Remove stale files, symlinks, and subdirectories in target_dir.
    for name, dst_entry in target_entries.items():
        src_entry = source_entries.get(name)
        dst_path = target_dir / name
        if dst_entry.is_symlink():
            dst_path.unlink()
        elif dst_entry.is_dir(follow_symlinks=False):
            if src_entry is None or not src_entry.is_dir(follow_symlinks=False):
                shutil.rmtree(dst_path)
        else:
            if src_entry is None or not src_entry.is_file(follow_symlinks=False):
                dst_path.unlink()

    # Sync files and recurse into subdirectories.
    for name in sorted(source_entries):
        src_entry = source_entries[name]
        src_path = source_dir / name
        dst_path = target_dir / name
        rel_name = f"{rel_prefix}/{name}"
        if src_entry.is_dir(follow_symlinks=False):
            existing_dst = target_entries.get(name)
            if existing_dst is not None and not existing_dst.is_dir(follow_symlinks=False):
                dst_path.unlink()
            dst_path.mkdir(exist_ok=True)
            _sync_dir(src_path, dst_path, rel_name, before, after, dirty)
            continue
        existing_dst = target_entries.get(name)
        if (
            existing_dst is not None
            and not existing_dst.is_symlink()
            and existing_dst.is_file(follow_symlinks=False)
        ):
            if rel_name in before and rel_name in after and rel_name not in dirty:
                unchanged = before[rel_name] == after[rel_name]
            else:
                src_stat = src_entry.stat(follow_symlinks=False)
                dst_stat = existing_dst.stat(follow_symlinks=False)
                if src_stat.st_ino == dst_stat.st_ino and src_stat.st_dev == dst_stat.st_dev:
                    unchanged = True
                elif src_stat.st_size != dst_stat.st_size:
                    unchanged = False
                else:
                    unchanged = sha256_file(src_path) == sha256_file(dst_path)
            if unchanged:
                continue
        _link_or_copy(src_path, dst_path)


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
    _sync_dir(source, target, "atti", before, after, dirty)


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


def _commit_revisions(cwd: str, parent: str, revisions: list[ActRevision]) -> str:
    """Stream dated trees without changing HEAD or the validated snapshot index."""
    if not revisions:
        return parent
    author = git(["var", "GIT_AUTHOR_IDENT"], cwd).stdout.rstrip().rsplit(" ", 2)[0]
    committer = git(["var", "GIT_COMMITTER_IDENT"], cwd).stdout.rstrip().rsplit(" ", 2)[0]
    ref = f"refs/italia-corpus/revisions-{uuid4().hex}"
    with subprocess.Popen(
        ["git", "fast-import", "--quiet", "--done"], cwd=cwd,
        stdin=subprocess.PIPE, stdout=subprocess.PIPE,
    ) as process:
        assert process.stdin and process.stdout
        stream = process.stdin
        groups = groupby(revisions, key=lambda revision: revision.when)
        for mark, (when, group) in enumerate(groups, 1):
            changes = list(group)
            descriptions = [f"{r.stamp} {r.event} {r.urn}" for r in changes]
            title = descriptions[0] if len(changes) == 1 else f"{when.date()} · {len(changes)} atti"
            message = f"atti: {title}"
            if len(changes) > 1:
                message += "\n\n" + "\n".join(descriptions)
            encoded = (message + "\n").encode()
            stamp = f"{int(when.timestamp())} {when:%z}"
            stream.write((
                f"commit {ref}\nmark :{mark}\n"
                f"author {author} {stamp}\ncommitter {committer} {stamp}\n"
                f"data {len(encoded)}\n"
            ).encode())
            stream.write(encoded)
            if mark == 1:
                stream.write(f"from {parent}\n".encode())
            for revision in changes:
                path = json.dumps(revision.path, ensure_ascii=False)
                markdown = revision.markdown.encode()
                stream.write(f"M 100644 inline {path}\ndata {len(markdown)}\n".encode())
                stream.write(markdown)
                stream.write(b"\n")
            stream.write(b"\n")
        # Obtain the last commit directly, dropping the private ref before the import ends.
        stream.write(f"get-mark :{mark}\nreset {ref}\nfrom {'0' * len(parent)}\n\ndone\n".encode())
        stream.close()
        head = process.stdout.readline().decode("ascii").strip()
        if process.wait() or not re.fullmatch(r"[a-f0-9]+", head) or len(head) != len(parent):
            raise QualityGateError("Git revision import failed")
        return head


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
    diff_cached = git(["diff", "--cached", "--quiet", "HEAD", "--"], str(clone_dir), check=False)
    if diff_cached.returncode == 0:
        return None
    if diff_cached.returncode != 1:
        raise RuntimeError(f"git diff --cached failed: {redact(diff_cached.stderr)}")
    if _only_markdown_link_changes(clone_dir):
        raise QualityGateError("refusing a snapshot made only of Markdown link-target changes")
    base_tag = f"snapshot-{date.today().isoformat()}"
    cwd = str(clone_dir)
    tag = base_tag
    suffix = 2
    while (
        git(["rev-parse", "--verify", "--quiet", f"refs/tags/{tag}"], cwd, check=False).returncode
        == 0
    ):
        tag = f"{base_tag}.{suffix}"
        suffix += 1
    message = f"snapshot: {date.today().isoformat()}"
    if revisions:
        tree = git(["write-tree"], cwd).stdout.strip()
        parent = _commit_revisions(cwd, previous_sha, revisions)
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

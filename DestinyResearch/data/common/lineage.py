"""Shared physical source identity and qualified generator provenance.

Stat comparisons detect ordinary file changes/replacements, not every possible
concurrent mutation. Upstream writers must remain stopped throughout a build.
"""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
import os
from pathlib import Path
import re
import stat
import subprocess
from typing import BinaryIO


FILE_HASH_CHUNK_SIZE = 8 * 1024 * 1024


class SourceChangedError(RuntimeError):
    """The open source or its path no longer matches the original identity."""


@dataclass(frozen=True, slots=True)
class SourceStat:
    device: int
    inode: int
    size_bytes: int
    mtime_ns: int
    ctime_ns: int

    @classmethod
    def from_stat(cls, info: os.stat_result) -> SourceStat:
        if not stat.S_ISREG(info.st_mode):
            raise ValueError("Source must be a regular file")
        return cls(info.st_dev, info.st_ino, info.st_size,
                   info.st_mtime_ns, info.st_ctime_ns)


@dataclass(frozen=True, slots=True)
class SourceFingerprint:
    relative_path: str
    sha256: str
    stat: SourceStat


@dataclass(frozen=True, slots=True)
class GeneratorIdentity:
    version: str
    git_commit: str

    def __post_init__(self) -> None:
        if not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", self.version):
            raise ValueError("Expected a numeric major.minor.patch generator version")
        if not re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", self.git_commit):
            raise ValueError("Expected a full lowercase Git commit hash")


def _assert_stat_unchanged(path: Path, source: BinaryIO, expected: SourceStat) -> None:
    try:
        opened = SourceStat.from_stat(os.fstat(source.fileno()))
        current = SourceStat.from_stat(path.lstat())
    except (OSError, ValueError) as exc:
        raise SourceChangedError(f"Cannot verify source identity: {path}") from exc
    if opened != expected or current != expected:
        raise SourceChangedError(f"Source changed or was replaced: {path}")


def assert_source_unchanged(path: Path, source: BinaryIO,
                            fingerprint: SourceFingerprint) -> None:
    """Check both the open descriptor and the current path before publication."""
    _assert_stat_unchanged(Path(path), source, fingerprint.stat)


def assert_source_path_unchanged(path: Path, fingerprint: SourceFingerprint) -> None:
    """Recheck the source path after reader closure, immediately before publish."""
    try:
        current = SourceStat.from_stat(Path(path).lstat())
    except (OSError, ValueError) as exc:
        raise SourceChangedError(f"Cannot verify source identity: {path}") from exc
    if current != fingerprint.stat:
        raise SourceChangedError(f"Source changed or was replaced: {path}")


def fingerprint_source(
    path: Path,
    source: BinaryIO,
    *,
    data_root: Path,
    chunk_size: int = FILE_HASH_CHUNK_SIZE,
) -> SourceFingerprint:
    """Hash exact bytes using the already-open descriptor; rewind on success.

    The caller owns the handle and must keep it open for Parquet extraction,
    verification, until the final descriptor check before closure. A source must
    be under DATA_ROOT; do not
    substitute a symlink target for its canonical physical partition identity.
    Root aliases are allowed, but symlinks redirecting below the root are not.
    """
    if type(chunk_size) is not int or chunk_size <= 0:
        raise ValueError("chunk_size must be a positive integer")
    root = Path(os.path.abspath(data_root))
    path = Path(os.path.abspath(path))
    relative = path.relative_to(root)
    if path.resolve(strict=True) != root.resolve(strict=True) / relative:
        raise ValueError("Source path redirects outside its canonical location")

    initial = SourceStat.from_stat(os.fstat(source.fileno()))
    _assert_stat_unchanged(path, source, initial)
    digest = hashlib.sha256()
    source.seek(0)
    bytes_read = 0
    while chunk := source.read(chunk_size):
        digest.update(chunk)
        bytes_read += len(chunk)
    if bytes_read != initial.size_bytes:
        raise SourceChangedError(f"Source size changed during hashing: {path}")
    _assert_stat_unchanged(path, source, initial)
    source.seek(0)
    return SourceFingerprint(relative.as_posix(), digest.hexdigest(), initial)


def _git(repo_root: Path, *args: str) -> str:
    """Resolve local Git state without a shell or network access."""
    try:
        result = subprocess.run(
            ["git", "-C", str(repo_root), *args],
            check=True, capture_output=True, text=True, timeout=30,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        raise RuntimeError(f"Cannot resolve qualified Git identity in {repo_root}") from exc
    return result.stdout.strip()


def resolve_git_identity(repo_root: Path, *, version: str) -> GeneratorIdentity:
    """Fail closed for a dirty or unidentified worktree.

    Qualified generation is supported from an identified Research checkout.
    Untracked nonignored files count as dirty, as do staged/unstaged changes
    and modified submodules. Ignored files follow the repository's Git policy.
    """
    root = Path(repo_root).resolve(strict=True)
    actual = Path(_git(root, "rev-parse", "--show-toplevel")).resolve(strict=True)
    if actual != root:
        raise RuntimeError("Expected the Research Git repository root")
    commit = _git(root, "rev-parse", "--verify", "HEAD")
    if _git(root, "status", "--porcelain=v1", "--untracked-files=all",
            "--ignore-submodules=none"):
        raise RuntimeError("Qualified generation requires a clean Git working tree")
    if _git(root, "rev-parse", "--verify", "HEAD") != commit:
        raise RuntimeError("Git HEAD changed while resolving generator identity")
    return GeneratorIdentity(version=version, git_commit=commit)

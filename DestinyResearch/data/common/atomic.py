"""Shared same-directory staging and failure-atomic file publication.

One writer per destination is an operational precondition. These functions
reject symlinked partition paths but are not locks against concurrent writers.
They guarantee normal process-exception atomicity, not power-loss durability.
"""
from __future__ import annotations

from contextlib import contextmanager
import logging
import os
from pathlib import Path
import stat
import tempfile
from typing import Iterator


log = logging.getLogger(__name__)


def check_partition_path(root: Path, path: Path, *, allow_missing: bool) -> None:
    """Reject noncanonical components, symlinks and nonregular leaf files.

    Root is the resolved data root. No I/O mutation occurs here.
    """
    relative = path.relative_to(root)
    if not relative.parts or ".." in relative.parts:
        raise ValueError(f"Invalid partition path: {path}")
    current = root
    for i, part in enumerate(relative.parts):
        current = current / part
        try:
            mode = current.lstat().st_mode
        except FileNotFoundError:
            if allow_missing:
                return
            raise
        expected = stat.S_ISREG if i == len(relative.parts) - 1 else stat.S_ISDIR
        if not expected(mode):
            raise ValueError(f"Symlink or unexpected file type in partition path: {current}")


def check_destination(root: Path, destination: Path, *, overwrite: bool) -> None:
    check_partition_path(root, destination, allow_missing=True)
    if destination.exists() and not overwrite:
        raise FileExistsError(f"Destination already exists: {destination}")


@contextmanager
def close_preserving_error(resource) -> Iterator:
    """Close before success; never replace the original exception on failure."""
    try:
        yield resource
    except BaseException:
        try:
            resource.close()
        except BaseException:
            try:
                log.debug("Ignoring secondary resource close error", exc_info=True)
            except Exception:
                pass
        raise
    else:
        resource.close()


@contextmanager
def staged_file(root: Path, destination: Path, *, overwrite: bool) -> Iterator[Path]:
    """Allocate a unique sibling; remove unpublished staging on every exit."""
    check_destination(root, destination, overwrite=overwrite)
    destination.parent.mkdir(parents=True, exist_ok=True)
    check_destination(root, destination, overwrite=overwrite)
    temporary = None
    try:
        # Keep the canonical destination untouched until explicit publish.
        with close_preserving_error(tempfile.NamedTemporaryFile(
            dir=destination.parent, prefix=f".{destination.name}.",
            suffix=".tmp", delete=False,
        )) as handle:
            temporary = Path(handle.name)
        yield temporary
    finally:
        if temporary is not None:
            try:
                temporary.unlink(missing_ok=True)
            except OSError:
                # A logging handler failure must not mask a build failure or
                # turn an already-published partition into a reported failure.
                try:
                    log.warning("Unable to clean staged file %s", temporary, exc_info=True)
                except Exception:
                    pass


def publish_staged(root: Path, temporary: Path, destination: Path,
                   *, overwrite: bool) -> None:
    """Publish a validated, closed staging file on the same filesystem."""
    if temporary.parent != destination.parent or temporary == destination:
        raise ValueError("Staging file must be a distinct sibling of destination")
    check_partition_path(root, temporary, allow_missing=False)
    check_destination(root, destination, overwrite=overwrite)
    # Under the single-writer precondition the checked target is stable.
    os.replace(temporary, destination)

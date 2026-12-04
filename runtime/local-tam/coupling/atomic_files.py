"""Crash-safe, create-only local filesystem publication for sealed artifacts.

Bytes are staged in an operation-scoped directory on the target filesystem,
fsynced, and published with an atomic hard-link create. Hard process/container
death can leave only non-authoritative staging residue. Stale residue is scavenged
on later operations and is never interpreted as proof of publication.
"""
from __future__ import annotations
import os
from pathlib import Path
import secrets
import shutil
import stat
import time

class AtomicCreateConflict(FileExistsError):
    pass

STAGING_DIR_NAME = ".lumen-atomic-staging"
STAGING_OPERATION_PREFIX = "op-"
DEFAULT_STALE_SECONDS = 24 * 60 * 60

def _fsync_directory(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY)
    try: os.fsync(fd)
    finally: os.close(fd)

def _staging_root(parent: Path) -> Path:
    root = parent / STAGING_DIR_NAME
    root.mkdir(mode=0o700, exist_ok=True)
    info = root.lstat()
    if stat.S_ISLNK(info.st_mode) or not stat.S_ISDIR(info.st_mode):
        raise OSError(f"atomic staging root is not a real directory: {root}")
    return root

def reap_stale_staging(parent: str | Path, *, older_than_seconds: int = DEFAULT_STALE_SECONDS, now: float | None = None) -> int:
    """Remove stale, non-authoritative staging directories without scavenger races.

    Missing paths are benign because staging residue never carries publication
    authority. Other filesystem errors remain visible and fail the caller closed.
    """
    parent = Path(parent); root = parent / STAGING_DIR_NAME
    try:
        info = root.lstat()
    except FileNotFoundError:
        return 0
    if stat.S_ISLNK(info.st_mode) or not stat.S_ISDIR(info.st_mode):
        raise OSError(f"atomic staging root is not a real directory: {root}")
    cutoff = (time.time() if now is None else float(now)) - max(0, int(older_than_seconds))
    removed = 0
    try:
        entries = list(root.iterdir())
    except FileNotFoundError:
        return 0
    for entry in entries:
        if not entry.name.startswith(STAGING_OPERATION_PREFIX): continue
        try: entry_info = entry.lstat()
        except FileNotFoundError: continue
        if stat.S_ISLNK(entry_info.st_mode) or not stat.S_ISDIR(entry_info.st_mode): continue
        if entry_info.st_mtime > cutoff: continue
        try:
            shutil.rmtree(entry)
        except FileNotFoundError:
            continue
        removed += 1
    if removed:
        try:
            _fsync_directory(root)
        except FileNotFoundError:
            pass
    return removed

def atomic_create_bytes(path: str | Path, data: bytes) -> None:
    if os.name == 'nt':
        from lumen_core.durable_files import publish_bytes
        try:
            publish_bytes(Path(path), data)
        except FileExistsError as exc:
            raise AtomicCreateConflict(str(path)) from exc
        return
    path = Path(path)
    if not isinstance(data, bytes): raise TypeError("atomic create requires bytes")
    path.parent.mkdir(parents=True, exist_ok=True)
    staging_root = _staging_root(path.parent)
    reap_stale_staging(path.parent)
    op_dir = staging_root / f"{STAGING_OPERATION_PREFIX}{os.getpid()}-{secrets.token_hex(12)}"
    op_dir.mkdir(mode=0o700)
    staging = op_dir / "payload.tmp"; fd = None
    try:
        flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
        if hasattr(os, "O_NOFOLLOW"): flags |= os.O_NOFOLLOW
        fd = os.open(staging, flags, 0o600)
        view = memoryview(data)
        while view:
            written = os.write(fd, view)
            if written <= 0: raise OSError("atomic staging write made no progress")
            view = view[written:]
        os.fsync(fd); os.close(fd); fd = None
        _fsync_directory(op_dir)
        try: os.link(staging, path)
        except FileExistsError as exc: raise AtomicCreateConflict(str(path)) from exc
        _fsync_directory(path.parent)
    finally:
        if fd is not None: os.close(fd)
        try: staging.unlink()
        except FileNotFoundError: pass
        try: op_dir.rmdir()
        except (FileNotFoundError, OSError): pass

def atomic_write_once_exact(path: str | Path, data: bytes, *, conflict_error: type[Exception]) -> None:
    """Create once or verify exact existing bytes without check-then-read races.

    A concurrent deleter can make a pathname disappear between any two filesystem
    operations. Observed disappearance is retried a bounded number of times and is
    converted to the caller's fail-closed conflict class rather than leaking a raw
    FileNotFoundError through the orchestration layer.
    """
    path = Path(path)
    if not isinstance(data, bytes):
        raise TypeError("atomic write-once requires bytes")

    for attempt in range(3):
        try:
            current = path.read_bytes()
        except FileNotFoundError:
            current = None

        if current is not None:
            if current != data:
                raise conflict_error(f"frozen artifact changed: {path.name}")
            return

        try:
            atomic_create_bytes(path, data)
            return
        except AtomicCreateConflict:
            try:
                current = path.read_bytes()
            except FileNotFoundError:
                if attempt < 2:
                    continue
                raise conflict_error(
                    f"frozen artifact unavailable during collision resolution: {path.name}"
                )
            if current != data:
                raise conflict_error(f"frozen artifact changed: {path.name}")
            return

    raise conflict_error(f"frozen artifact could not be stabilized: {path.name}")

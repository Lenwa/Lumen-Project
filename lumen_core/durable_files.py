"""Publish complete files on the local filesystem without partial authoritative bytes."""
from __future__ import annotations

import os
import tempfile
from pathlib import Path


def _publish(staged: Path, target: Path, replace: bool) -> None:
    if os.name == "nt":
        import ctypes
        from ctypes import wintypes
        move = ctypes.WinDLL("kernel32", use_last_error=True).MoveFileExW
        move.argtypes = [wintypes.LPCWSTR, wintypes.LPCWSTR, wintypes.DWORD]
        move.restype = wintypes.BOOL
        if not move(str(staged.resolve()), str(target.resolve()), 8 | (1 if replace else 0)):
            error = ctypes.get_last_error()
            if error in (80, 183):
                raise FileExistsError(str(target))
            raise ctypes.WinError(error)
    else:
        if replace:
            os.replace(staged, target)
        else:
            os.link(staged, target)
        fd = os.open(target.parent, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)


def publish_bytes(path: Path, raw: bytes, *, replace: bool = False) -> None:
    path = Path(path)
    if not isinstance(raw, bytes):
        raise TypeError("File publication requires bytes")
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, name = tempfile.mkstemp(prefix=".lumen-publish-", dir=path.parent)
    staged = Path(name)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(raw)
            stream.flush()
            os.fsync(stream.fileno())
        _publish(staged, path, replace)
    finally:
        staged.unlink(missing_ok=True)


def write_once(path: Path, raw: bytes) -> None:
    """Create or verify exactly; no new content digest is needed."""
    try:
        publish_bytes(path, raw)
    except FileExistsError:
        if Path(path).read_bytes() != raw:
            raise ValueError(f"Immutable file contains different bytes: {path}") from None

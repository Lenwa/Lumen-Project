"""Windows opened-handle identity and retained local-root custody.

This enforces routes for trusted callers, not protection against arbitrary code
running as the same Windows user. Unsupported native identity fails closed.
"""
from __future__ import annotations

import ctypes
from ctypes import wintypes
from functools import lru_cache
import os
from pathlib import Path
import re
import sys

_RESERVED = {'CON', 'PRN', 'AUX', 'NUL', 'CLOCK$', 'CONIN$', 'CONOUT$'} | {
    prefix + str(n) for prefix in ('COM', 'LPT') for n in range(1, 10)}
_DIRECTORY = 0x10
_REPARSE = 0x400
_SHARE_READ = 1
_SHARE_WRITE = 2
_OPEN_EXISTING = 3
_CREATE_NEW = 1
_BACKUP_SEMANTICS = 0x02000000
_OPEN_REPARSE_POINT = 0x00200000
_READ_ATTRIBUTES = 0x80
_GENERIC_READ = 0x80000000
_GENERIC_WRITE = 0x40000000


def safe_id(value: str) -> str:
    if (not isinstance(value, str) or re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_.-]{0,79}', value) is None
            or value.endswith('.') or value.split('.')[0].upper() in _RESERVED):
        raise ValueError('ID must be plain bounded data, never a path or device name')
    return value


def local_path(value) -> Path:
    if not isinstance(value, (str, Path)):
        raise ValueError('Explicit local absolute path required')
    raw = str(value)
    if ('\x00' in raw or not re.match(r'^[A-Za-z]:[\\/]', raw)
            or raw.startswith(('\\\\', '//')) or ':' in raw[2:]):
        raise ValueError('Only local drive-qualified absolute paths; no UNC/device/streams')
    parts = re.split(r'[\\/]', raw[3:])
    if any(part in ('.', '..') or part.endswith(('.', ' '))
           or part.split('.')[0].upper() in _RESERVED
           or any(char in part for char in '<>"|?*') for part in parts if part):
        raise ValueError('Path traversal/device/ambiguous components refused')
    return Path(raw)


def within_roots(path: Path, roots: tuple[Path, ...]) -> Path:
    path = local_path(path)
    if not isinstance(roots, (tuple, list)) or not roots:
        raise ValueError('Explicit approved roots required')
    approved = tuple(local_path(root) for root in roots)
    if not any(path == root or path.is_relative_to(root) for root in approved):
        raise ValueError('Path is outside approved roots')
    return path


class _FileTime(ctypes.Structure):
    _fields_ = [('low', wintypes.DWORD), ('high', wintypes.DWORD)]


class _FileInfo(ctypes.Structure):
    _fields_ = [('attributes', wintypes.DWORD), ('creation', _FileTime), ('access', _FileTime),
                ('write', _FileTime), ('volume', wintypes.DWORD), ('size_high', wintypes.DWORD),
                ('size_low', wintypes.DWORD), ('links', wintypes.DWORD),
                ('index_high', wintypes.DWORD), ('index_low', wintypes.DWORD)]


class _FileIdInfo(ctypes.Structure):
    _fields_ = [('volume', ctypes.c_uint64), ('file_id', ctypes.c_ubyte * 16)]


@lru_cache(maxsize=1)
def _native_api():
    if os.name != 'nt' or not hasattr(ctypes, 'WinDLL'):
        raise ValueError('Native Windows identity verification unavailable')
    try:
        api = ctypes.WinDLL('kernel32', use_last_error=True)
        api.CreateFileW.argtypes = [wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD,
                                   ctypes.c_void_p, wintypes.DWORD, wintypes.DWORD, wintypes.HANDLE]
        api.CreateFileW.restype = wintypes.HANDLE
        api.CloseHandle.argtypes = [wintypes.HANDLE]
        api.CloseHandle.restype = wintypes.BOOL
        api.GetFileInformationByHandle.argtypes = [wintypes.HANDLE, ctypes.POINTER(_FileInfo)]
        api.GetFileInformationByHandle.restype = wintypes.BOOL
        api.GetFileInformationByHandleEx.argtypes = [wintypes.HANDLE, ctypes.c_int, ctypes.c_void_p, wintypes.DWORD]
        api.GetFileInformationByHandleEx.restype = wintypes.BOOL
        api.GetFinalPathNameByHandleW.argtypes = [wintypes.HANDLE, wintypes.LPWSTR, wintypes.DWORD, wintypes.DWORD]
        api.GetFinalPathNameByHandleW.restype = wintypes.DWORD
        api.GetFileAttributesW.argtypes = [wintypes.LPCWSTR]
        api.GetFileAttributesW.restype = wintypes.DWORD
    except (OSError, AttributeError) as exc:
        raise ValueError('Native Windows identity verification unavailable') from exc
    return api


def _information(api, handle):
    basic, identity = _FileInfo(), _FileIdInfo()
    if not api.GetFileInformationByHandle(handle, ctypes.byref(basic)):
        raise ctypes.WinError(ctypes.get_last_error())
    if not api.GetFileInformationByHandleEx(handle, 18, ctypes.byref(identity), ctypes.sizeof(identity)):
        raise ValueError('Native 128-bit file identity verification unavailable')
    size = api.GetFinalPathNameByHandleW(handle, None, 0, 0)
    if not size:
        raise ValueError('Native final path verification unavailable')
    buffer = ctypes.create_unicode_buffer(size + 1)
    written = api.GetFinalPathNameByHandleW(handle, buffer, len(buffer), 0)
    if not written or written >= len(buffer):
        raise ValueError('Native final path verification unavailable')
    final = buffer.value
    if not final.startswith('\\\\?\\') or final[4:].startswith('UNC\\'):
        raise ValueError('Native final path must be local')
    path = local_path(final[4:])
    identifier = 'windows:' + format(identity.volume, '016x') + ':' + bytes(identity.file_id).hex()
    return basic, identifier, path


def _open_native(api, path, *, directory=False, mode='rb'):
    sys.audit('lumen.checked_open', str(path), mode == 'xb', directory)
    # Metadata-only directory handles do not enforce delete/rename sharing on
    # Windows. Read access makes the retained chain's no-delete sharing effective;
    # callers must have read permission on each approved directory component.
    access = _GENERIC_READ if directory else (_READ_ATTRIBUTES if mode == 'sqlite_rw' else _GENERIC_READ)
    if mode == 'xb':
        access |= _GENERIC_WRITE
    # Child publication needs parent write sharing. The held directory itself
    # remains immovable because DELETE sharing is never granted.
    share = _SHARE_READ | (_SHARE_WRITE if directory or mode in ('sqlite_rw','sqlite_shared') else 0)
    flags = _OPEN_REPARSE_POINT | (_BACKUP_SEMANTICS if directory else 0)
    handle = api.CreateFileW(str(path), access, share, None, _CREATE_NEW if mode == 'xb' else _OPEN_EXISTING,
                             flags, None)
    if handle == ctypes.c_void_p(-1).value:
        error = ctypes.WinError(ctypes.get_last_error())
        error.filename = str(path)
        raise error
    try:
        basic, identity, final = _information(api, handle)
        if basic.attributes & _REPARSE:
            raise ValueError('Native reparse point refused before reading')
        if bool(basic.attributes & _DIRECTORY) != directory:
            raise ValueError('Expected directory' if directory else 'Expected a regular file')
        if not directory and basic.links != 1:
            raise ValueError('Native hard link alias refused before reading')
        if os.path.normcase(str(final)) != os.path.normcase(str(path)):
            raise ValueError('Native final path differs from checked path')
        return handle, identity, final
    except BaseException:
        api.CloseHandle(handle)
        raise


class CheckedFile:
    """Opened identity plus locked directory chain; close explicitly or with with."""
    def __init__(self, path: Path, *, mode: str, roots: tuple[Path, ...], expected_identity=None):
        if mode not in ('rb', 'xb', 'dir', 'sqlite_rw', 'sqlite_shared'):
            raise ValueError('Unsupported checked file mode')
        self.path = within_roots(path, roots)
        self.roots = tuple(local_path(root) for root in roots)
        self.mode = mode
        self._api = _native_api()
        self._held = []
        self._handle = None
        self.file = None
        self._closed = False
        try:
            approved = max((root for root in self.roots if self.path == root or self.path.is_relative_to(root)),
                           key=lambda root: len(root.parts))
            # Inspect ancestors without requesting a profile-directory handle.
            # Root custody then prevents moving its containing directory tree.
            for ancestor in reversed(approved.parents):
                sys.audit('lumen.checked_metadata', str(ancestor))
                attributes = self._api.GetFileAttributesW(str(ancestor))
                if attributes == 0xffffffff:
                    raise ValueError('Native ancestor metadata verification unavailable')
                if attributes & _REPARSE:
                    raise ValueError('Native ancestor reparse point refused before reading')
            # Retain the approved root and each child component through file use.
            chain = [ancestor for ancestor in reversed(self.path.parents)
                     if ancestor == approved or ancestor.is_relative_to(approved)]
            for ancestor in chain:
                handle, identity, final = _open_native(self._api, ancestor, directory=True)
                self._held.append((handle, identity, final))
            handle, identity, final = _open_native(self._api, self.path, directory=mode == 'dir', mode=mode)
            self._handle, self.identity, self.path = handle, identity, final
            if expected_identity is not None and identity != expected_identity:
                raise ValueError('Opened file identity differs from expected identity')
            if mode in ('rb', 'xb'):
                import msvcrt
                flags = os.O_BINARY | (os.O_RDWR if mode == 'xb' else os.O_RDONLY)
                descriptor = msvcrt.open_osfhandle(handle, flags)
                self._handle = None  # The CRT descriptor now owns the native handle.
                try:
                    self.file = os.fdopen(descriptor, 'w+b' if mode == 'xb' else 'rb')
                except BaseException:
                    os.close(descriptor)
                    raise
            self.verify()
        except BaseException:
            self.close()
            raise

    def _current_handle(self):
        if self.file is not None:
            import msvcrt
            return msvcrt.get_osfhandle(self.file.fileno())
        return self._handle

    def fileno(self):
        if self.file is None:
            raise ValueError('Directory/SQLite custody has no content stream')
        return self.file.fileno()

    def verify(self) -> None:
        if self._closed:
            raise ValueError('Checked file is closed')
        for handle, identity, path in self._held:
            basic, actual, final = _information(self._api, handle)
            if actual != identity or basic.attributes & _REPARSE or final != path:
                raise ValueError('Directory identity changed during checked custody')
        basic, actual, final = _information(self._api, self._current_handle())
        if actual != self.identity or final != self.path or basic.attributes & _REPARSE:
            raise ValueError('File identity changed during checked custody: '+str(self.path))
        if self.mode != 'dir' and basic.links != 1:
            raise ValueError('Native hard link alias introduced during checked custody')
        within_roots(final, self.roots)
        # Reopen the name against the retained identity, without reading content.
        mode = 'sqlite_shared' if self.mode=='sqlite_shared' else ('sqlite_rw' if self.mode in ('sqlite_rw', 'xb') else 'rb')
        handle, identity, _ = _open_native(self._api, self.path, directory=self.mode == 'dir', mode=mode)
        try:
            if identity != self.identity:
                raise ValueError('Reopened file identity changed')
        finally:
            self._api.CloseHandle(handle)

    def close(self):
        if self._closed:
            return
        self._closed = True
        if self.file is not None:
            self.file.close()
        if self._handle is not None:
            self._api.CloseHandle(self._handle)
        for handle, _, _ in reversed(self._held):
            self._api.CloseHandle(handle)
        self._held.clear()

    def __enter__(self):
        self.verify()
        return self

    def __exit__(self, exc_type, exc, traceback):
        try:
            if exc_type is None:
                self.verify()
        finally:
            self.close()


CheckedDirectory = CheckedFile


def open_checked(path: Path, *, mode: str, roots: tuple[Path, ...], expected_identity=None) -> CheckedFile:
    return CheckedFile(path, mode=mode, roots=roots, expected_identity=expected_identity)


def hold_directory(path: Path, *, roots: tuple[Path, ...]) -> CheckedDirectory:
    return open_checked(path, mode='dir', roots=roots)


def checked_directory(path: Path, *, roots: tuple[Path, ...]) -> Path:
    """One-shot validation; use hold_directory while creating/reading children."""
    with hold_directory(path, roots=roots) as checked:
        return checked.path

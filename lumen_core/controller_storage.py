"""Pinned native SQLite custody; no content-store routing or default paths."""
from contextlib import contextmanager, closing
from pathlib import Path
import ctypes
from ctypes import wintypes
import hashlib
import json
import os
import sqlite3
from .investigation.paths import open_checked, local_path


class DatabaseBusy(TimeoutError):
    """The shared database queue timed out before acquiring custody."""


@contextmanager
def _custody_mutex(identity):
    # A named native mutex serializes this file across threads and processes.
    # File identity, not a pathname alias, names the lock.
    name = 'Local\\LumenController-'+hashlib.sha256(
        json.dumps(identity,sort_keys=True).encode()).hexdigest()
    api = ctypes.WinDLL('kernel32',use_last_error=True)
    api.CreateMutexW.argtypes = [ctypes.c_void_p,wintypes.BOOL,wintypes.LPCWSTR]
    api.CreateMutexW.restype = wintypes.HANDLE
    api.WaitForSingleObject.argtypes = [wintypes.HANDLE,wintypes.DWORD]
    api.WaitForSingleObject.restype = wintypes.DWORD
    api.ReleaseMutex.argtypes = [wintypes.HANDLE]
    api.CloseHandle.argtypes = [wintypes.HANDLE]
    handle = api.CreateMutexW(None,False,name)
    if not handle:
        raise ctypes.WinError(ctypes.get_last_error())
    acquired = False
    try:
        result = api.WaitForSingleObject(handle,5000)
        if result==0x102:
            raise DatabaseBusy('Controller database custody is busy')
        if result not in (0,0x80):
            raise ctypes.WinError(ctypes.get_last_error())
        acquired = True
        yield
    finally:
        if acquired:
            api.ReleaseMutex(handle)
        api.CloseHandle(handle)


@contextmanager
def database_custody(path, *, roots=None, expected_identity=None):
    """Coordinate direct SQLite clients with the existing native controller queue.

    The portable notebook utilities remain usable elsewhere; the native
    controller is Windows-only. Native failures on Windows never bypass custody.
    """
    if os.name!='nt':
        yield
        return
    path=local_path(path)
    with open_checked(path,mode='sqlite_shared',roots=roots if roots is not None else (path.parent,),
                      expected_identity=expected_identity) as held, _custody_mutex(held.identity):
        yield


class BoundDatabase:
    def __init__(self, path, application_id):
        self.path = local_path(path)
        self.application_id = application_id
        self.roots = (self.path.parent,)
        self.identity = None
        with open_checked(self.path, mode='sqlite_shared', roots=self.roots) as held:
            self.identity = held.identity
            with _custody_mutex(self.identity):
                self._sidecars()
                with closing(sqlite3.connect(self.path.as_uri()+'?mode=ro', uri=True)) as db:
                    db.execute('PRAGMA query_only=ON')
                    if db.execute('PRAGMA application_id').fetchone()[0] != application_id:
                        raise ValueError('Wrong controller database identity')
                    if db.execute('PRAGMA journal_mode').fetchone()[0] != 'delete':
                        raise ValueError('Controller database requires DELETE journal mode')

    def _sidecars(self):
        if any(Path(str(self.path)+s).exists() for s in ('-wal','-shm','-journal')):
            raise ValueError('Controller database has unverified sidecars')

    @contextmanager
    def connection(self, write=False):
        # A real shared-read handle denies deletion/rename on Windows. Metadata-
        # only handles validate identity but do not provide that lifetime hold.
        with open_checked(self.path, mode='sqlite_shared', roots=self.roots,
                          expected_identity=self.identity), _custody_mutex(self.identity):
            self._sidecars()
            with closing(sqlite3.connect(self.path.as_uri()+('?mode=rw' if write else '?mode=ro'),
                                        uri=True, timeout=5)) as db:
                db.row_factory = sqlite3.Row
                db.execute('PRAGMA foreign_keys=ON')
                if not write:
                    db.execute('PRAGMA query_only=ON')
                db.execute('BEGIN IMMEDIATE' if write else 'BEGIN')
                try:
                    if db.execute('PRAGMA application_id').fetchone()[0] != self.application_id:
                        raise ValueError('Controller database identity changed')
                    yield db
                    if write:
                        db.commit()
                except BaseException:
                    db.rollback()
                    raise

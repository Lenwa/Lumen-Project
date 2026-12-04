"""Workspace-only extension and pinned content store. No History imports or connections."""
from contextlib import contextmanager, closing
from datetime import datetime
from pathlib import Path
import sqlite3
import threading
from .controller_clock import default_clock
from .controller_storage import BoundDatabase
from .workspace_store import WorkspaceStore, APP_ID


def migrate_workspace(path, expected_store_id):
    bound = BoundDatabase(path, APP_ID)
    legacy = WorkspaceStore(bound.path)
    if legacy.store_id != expected_store_id:
        raise ValueError('Workspace store identity differs from explicit configuration')
    with bound.connection() as source:
        version = source.execute("SELECT value FROM workspace_schema_meta WHERE key='controller_schema_version'").fetchone()
        if version:
            if version[0] != '1':
                raise ValueError('Unsupported Workspace controller extension')
            return {'status':'ALREADY_CURRENT'}
        backup = bound.path.with_suffix(bound.path.suffix+'.pre-controller.bak')
        with backup.open('xb'):
            pass
        with closing(sqlite3.connect(backup)) as destination:
            source.backup(destination)
        with closing(sqlite3.connect(backup.as_uri()+'?mode=ro',uri=True)) as verified:
            if verified.execute('PRAGMA integrity_check').fetchone()[0] != 'ok':
                raise ValueError('Workspace migration backup verification failed')
            if verified.execute("SELECT value FROM workspace_schema_meta WHERE key='store_id'").fetchone()[0] != expected_store_id:
                raise ValueError('Backup store identity mismatch')
    with bound.connection(True) as db:
        if db.execute("SELECT value FROM workspace_schema_meta WHERE key='store_id'").fetchone()[0] != expected_store_id:
            raise ValueError('Workspace identity changed before migration')
        sql = (Path(__file__).parents[1]/'schema/workspace_controller.sql').read_text(encoding='utf-8')
        statement = ''
        for line in sql.splitlines(keepends=True):
            statement += line
            if sqlite3.complete_statement(statement):
                db.execute(statement)
                statement = ''
        if statement.strip():
            raise ValueError('Incomplete migration statement')
        db.execute("INSERT INTO workspace_schema_meta VALUES('controller_schema_version','1')")
    return {'status':'MIGRATED','backup':str(backup),'store_id':expected_store_id}


class ControllerStore(WorkspaceStore):
    def __init__(self, path, expected_store_id, *, clock=default_clock):
        self.bound = BoundDatabase(path, APP_ID)
        self._local = threading.local()
        self.host_clock = clock
        self.expected_store_id = expected_store_id
        self.path, self.store_id = self.bound.path, expected_store_id
        self.clock = self._time
        with self.connection() as db:
            version = db.execute("SELECT value FROM workspace_schema_meta WHERE key='controller_schema_version'").fetchone()
            if version is None or version[0] != '1':
                raise ValueError('Explicit Workspace controller migration required')

    def _time(self):
        stamp = getattr(self._local,'stamp',None)
        return datetime.fromisoformat(stamp.recorded_at) if stamp else self.host_clock.now()

    @contextmanager
    def connection(self, write=False):
        current = getattr(self._local,'db',None)
        if current is not None:
            if write and not self._local.write:
                raise ValueError('Cannot upgrade a read transaction')
            yield current
            return
        with self.bound.connection(write) as db:
            self._check_database(db)
            self._local.db, self._local.write = db, write
            try:
                yield db
                self._check_database(db)
            finally:
                self._local.db = None

    @contextmanager
    def mutation(self, stamp):
        self._local.stamp = stamp
        try:
            with self.connection(True) as db:
                yield db
        finally:
            self._local.stamp = None

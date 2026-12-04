"""Explicit custody of a disposable index, separate from the durable Journal."""
from contextlib import closing
import json
from pathlib import Path
import sqlite3

from .paths import open_checked

NAME='search-cache.db'
APP_ID=1280266826
VERSION=1


def _receipt(db):
    rows=db.execute("SELECT payload FROM journal_entry WHERE kind='CACHE_CREATED'").fetchall()
    if len(rows)>1:
        raise ValueError('Ambiguous cache custody')
    from .journal import semantic_payload
    return semantic_payload(rows[0][0]) if rows else None


def ensure_cache(journal):
    """Bootstrap only; never replace missing or orphaned retained custody."""
    with journal.writer(), journal.connection(True) as db:
        if db.execute('PRAGMA user_version').fetchone()[0]!=3:
            raise ValueError('Legacy inline index preserved; start a new research run')
        if _receipt(db) is not None:
            return
        path=journal.directory/NAME
        with open_checked(path,mode='xb',roots=journal.config.approved_roots):
            pass
        with open_checked(path,mode='sqlite_rw',roots=journal.config.approved_roots) as checked:
            with closing(sqlite3.connect(path.as_uri()+'?mode=rw',uri=True)) as cache:
                cache.execute('PRAGMA journal_mode=DELETE')
                cache.execute('PRAGMA synchronous=FULL')
                cache.executescript((Path(__file__).parents[2]/'schema/investigation_search.sql').read_text())
                cache.execute('INSERT INTO cache_run VALUES(?)',(journal.config.run_id,))
                cache.commit()
            journal._event(db,'CACHE_CREATED',{'file':NAME,'native_identity':checked.identity,
                'run_id':journal.config.run_id,'schema':VERSION})


def attach_cache(journal,db,custody,write):
    """Attach only the native file bound by the immutable Journal receipt."""
    if db.execute('PRAGMA user_version').fetchone()[0]!=3:
        raise ValueError('Legacy inline index preserved; start a new research run')
    receipt=_receipt(db)
    if (not isinstance(receipt,dict) or set(receipt)!={'file','native_identity','run_id','schema'}
            or receipt['file']!=NAME or receipt['run_id']!=journal.config.run_id
            or receipt['schema']!=VERSION or not isinstance(receipt['native_identity'],str)):
        raise ValueError('Search cache custody unavailable; bootstrap explicitly')
    path=journal.directory/NAME
    if any(path.with_name(NAME+suffix).exists() for suffix in ('-wal','-shm')):
        raise ValueError('Search cache WAL route is unsupported')
    custody.enter_context(open_checked(path,mode='sqlite_rw',roots=journal.config.approved_roots,
                                      expected_identity=receipt['native_identity']))
    with path.open('rb') as stream:
        header=stream.read(100)
    if (len(header)!=100 or header[:16]!=b'SQLite format 3\x00'
            or int.from_bytes(header[68:72],'big')!=APP_ID
            or int.from_bytes(header[60:64],'big')!=VERSION
            or header[18:20]!=b'\x01\x01'):
        raise ValueError('Search cache header identity/schema failure')
    db.execute('ATTACH DATABASE ? AS search_cache',
               (path.as_uri()+('?mode=rw' if write else '?mode=ro'),))
    if (db.execute('PRAGMA search_cache.application_id').fetchone()[0]!=APP_ID
            or db.execute('PRAGMA search_cache.user_version').fetchone()[0]!=VERSION
            or [row[0] for row in db.execute('SELECT id FROM search_cache.cache_run')]!=[journal.config.run_id]):
        raise ValueError('Search cache run/schema mismatch')
    if db.execute('PRAGMA main.journal_mode').fetchone()[0]!='delete' or db.execute('PRAGMA search_cache.journal_mode').fetchone()[0]!='delete':
        raise ValueError('Atomic cache publication requires DELETE journals')
    if write:
        db.execute('PRAGMA main.synchronous=FULL')
        db.execute('PRAGMA search_cache.synchronous=FULL')

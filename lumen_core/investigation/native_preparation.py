"""Reverify disposable preparation against its append-only Journal receipt."""
import hashlib
import json
import sqlite3
import time
from contextlib import contextmanager

from .cache_verification import RowChecksums
from .journal import encoded

SCHEMA='LUMEN-NATIVE-PREPARATION-2'


class PreparationDigest:
    """The same ordered receipt stream during creation and later verification."""
    def __init__(self,deadline):
        self.deadline=deadline
        self.result=hashlib.sha256()

    def add(self,table,row):
        if time.monotonic()>self.deadline:
            raise TimeoutError('Native preparation verification deadline')
        payload=encoded({'table':table,'row':list(row)}).encode('utf-8')
        self.result.update(payload);self.result.update(b'\n')
        return payload

    def hexdigest(self):
        return self.result.hexdigest()


def preparation_digest(db,deadline,views,*,row_checksums=None):
    """Bind documents, their routing columns, and ordered relationship rows."""
    result=PreparationDigest(deadline)
    from .native_lookup import document_rows
    for route,document in document_rows(db,views,deadline):
        payload=result.add('search_document',document)
        result.add('native_prepared_lookup',route)
        if row_checksums is not None:
            row_checksums.add('search_document',document,payload)
            fts=(document[0],document[3])
            row_checksums.add('search_fts',fts,encoded({'table':'search_fts','row':list(fts)}).encode('utf-8'))
    for row in db.execute('SELECT id,generation,source,target,label,qualification FROM search_cache.native_prepared_relation ORDER BY id'):
        payload=result.add('relation_projection',row)
        if row_checksums is not None:
            row_checksums.add('relation_projection',row,payload)
    return result.hexdigest()


def prepare_or_verify(journal,db,views,publication,deadline):
    """Called only after native publication and FTS validation under custody."""
    from .history_native_index import query_views
    from .retained_relations import maintain
    maintain(journal,db,publication,deadline)
    binding={'schema':SCHEMA,'vector':views.vector_id,
             'projection_sha256':publication['projection_sha256'],
             'projection_revision':publication['projection_revision'],
             'head_sequence':publication['head_sequence']}
    row=db.execute("SELECT payload FROM journal_entry WHERE kind='NATIVE_PREPARED' ORDER BY sequence DESC LIMIT 1").fetchone()
    receipt=json.loads(row[0]) if row else {}
    if all(receipt.get(key)==value for key,value in binding.items()):
        checksums=RowChecksums()
        try:
            actual=preparation_digest(db,deadline,views,row_checksums=checksums)
        except sqlite3.OperationalError as exc:
            if 'no such table' not in str(exc):
                raise
        except (ValueError,TypeError,AttributeError):
            # Alias hashes decode disposable records during the same scan.
            # Malformed records cannot earn trust; regenerate them below.
            pass
        else:
            if actual==receipt.get('prepared_sha256'):
                return checksums
    # Legacy preparations have no trusted receipt. Changed views or damaged
    # disposable rows are regenerated from the already verified publication.
    _,checksums=query_views(db,views,deadline=deadline)
    prepared_sha256=checksums.prepared_sha256
    journal._event(db,'NATIVE_PREPARED',dict(binding,prepared_sha256=prepared_sha256))
    return checksums


def preparation_footprint(db,checksums,policy):
    footprint=db.execute("SELECT coalesce(sum(pgsize),0) FROM dbstat('search_cache') WHERE name LIKE 'history_%' OR name LIKE 'native_prepared_%' OR name LIKE 'sqlite_autoindex_native_prepared_%'").fetchone()[0]
    if footprint>policy.index_bytes:
        raise ValueError('INDEX_LIMIT: native query preparation exceeds budget')
    checksums.native_footprint=footprint


@contextmanager
def published_connection(journal,views,policy):
    """Commit publication and preparation before offering reusable trust.

    The post-commit callback still holds native custody. Reacquire the SQLite
    writer lock before sampling trust; any external commit in the gap means
    the next read must verify normally instead. No uncommitted work is trusted.
    """
    from .cache_verification import verification_token,remember_verified,forget_verified
    deadline=time.monotonic()+policy.bootstrap_seconds
    if journal.active_attempt:
        deadline=min(deadline,journal.active_attempt['deadline'])
    pending=None
    def committed(db):
        try:
            db.execute('BEGIN IMMEDIATE')
            publication,checksums,version=pending
            if db.execute('PRAGMA search_cache.data_version').fetchone()[0]!=version:
                forget_verified(journal)
                return
            token=verification_token(journal,publication)+('native-preparation-4',)
            remember_verified(token,time.monotonic(),checksums)
        except Exception:
            # Publication is already durable. Optional memoization must never
            # turn its successful commit into a reported rollback or old view.
            # Ordinary retrieval will establish trust again before using it.
            forget_verified(journal)
    try:
        with journal.writer(),journal.connection(True,index=True,after_commit=committed) as db:
            db.set_progress_handler(lambda:int(time.monotonic()>deadline),1000)
            version=db.execute('PRAGMA search_cache.data_version').fetchone()[0]
            yield db
            publication=json.loads(db.execute("SELECT payload FROM journal_entry WHERE kind='INDEX_PUBLISHED' AND json_extract(payload,'$.vector')=? ORDER BY sequence DESC LIMIT 1",(views.vector_id,)).fetchone()[0])
            checksums=prepare_or_verify(journal,db,views,publication,deadline)
            preparation_footprint(db,checksums,policy)
            pending=publication,checksums,version
    except BaseException:
        forget_verified(journal)
        raise

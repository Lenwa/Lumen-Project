"""Disposable, versioned lexical and structural projections of sealed views."""
import time
import hashlib
import json
from contextlib import nullcontext
from pathlib import Path
from uuid import uuid4
from .journal import encoded, digest

RELATION_QUERY = ('SELECT id,generation,source,target,label,qualification FROM ('
    'SELECT id,generation,source,target,label,qualification FROM relation_projection WHERE generation=? AND source=? '
    'UNION SELECT id,generation,source,target,label,qualification FROM relation_projection WHERE generation=? AND target=?'
    ') ORDER BY id')


def index_footprint(db):
    return db.execute("SELECT coalesce(sum(pgsize),0) FROM dbstat('search_cache') WHERE name LIKE 'search_%' OR name='relation_projection' OR name LIKE 'idx_relation_%' OR name LIKE 'sqlite_autoindex_search_document_%'").fetchone()[0]


def ensure_relation_indexes(db,*,max_bytes=None):
    """Physical acceleration of an owned cache; logical projection is unchanged."""
    for endpoint in ('source','target'):
        db.execute('CREATE INDEX IF NOT EXISTS search_cache.idx_relation_'+endpoint+
                   ' ON relation_projection(generation,'+endpoint+',id)')
    if max_bytes is not None and index_footprint(db)>max_bytes:
        raise ValueError('INDEX_LIMIT')


def index_digest(db,deadline,*,row_checksums=None):
    """Bind logical documents, FTS contents and directed projections to publication."""
    result=hashlib.sha256()
    for name,order in (('search_document','address'),('relation_projection','id'),('search_fts','address,text')):
        for row in db.execute('SELECT * FROM '+name+' ORDER BY '+order):
            if time.monotonic()>deadline:
                raise TimeoutError('Index checksum deadline')
            payload=encoded({'table':name,'row':list(row)}).encode('utf-8')
            result.update(payload)
            result.update(b'\n')
            if row_checksums is not None:
                row_checksums.add(name,row,payload)
    return result.hexdigest()


def build_index(journal, views, policy, *, transaction=None, retained_publication=None,source_config=None):
    from .history_native import is_history_native
    if is_history_native(views):
        from .history_native_index import publish_history_index
        from .search_cache import ensure_cache
        if transaction is None:
            ensure_cache(journal)
            from .native_preparation import published_connection
            with published_connection(journal,views,policy) as db:
                return publish_history_index(journal,views,transaction=db,source_config=source_config,policy=policy)
        return publish_history_index(journal,views,transaction=transaction,source_config=source_config,policy=policy)
    from .views import verify_views, RouteGuard
    from .adapters.core import CoreAdapter
    deadline=time.monotonic()+policy.bootstrap_seconds
    if journal.active_attempt is not None:
        deadline=min(deadline,journal.active_attempt['deadline'])
    verify_views(views,deadline)
    decoder_version=json.loads(views.manifest_bytes)['decoder_version']
    if views.vector_id != journal.views.vector_id:
        raise ValueError('Index vector differs from journal')
    guard=RouteGuard(journal,journal.config,views)
    adapters=[CoreAdapter(views,guard)]
    if any(b.store_kind=='WORKSPACE' for b in views.bindings):
        from .adapters.workspace import WorkspaceAdapter
        adapters.append(WorkspaceAdapter(views,guard))
    generation=retained_publication['generation'] if retained_publication else str(uuid4())
    if retained_publication and retained_publication['vector']!=views.vector_id:
        raise ValueError('Retained index source mismatch')
    size=0
    if transaction is None:
        from .search_cache import ensure_cache
        ensure_cache(journal)
    with (journal.connection(True,index=True) if transaction is None else nullcontext(transaction)) as db:
        if transaction is not None:
            if not db.in_transaction:
                raise ValueError('Index transaction must already be active')
            main=next((r for r in db.execute('PRAGMA database_list') if r[1]=='main'),None)
            if main is None or Path(main[2]).resolve()!=journal.path.resolve():
                raise ValueError('Index transaction belongs to a different journal')
            cache=next((r for r in db.execute('PRAGMA database_list') if r[1]=='search_cache'),None)
            if cache is None or Path(cache[2]).resolve()!=(journal.directory/'search-cache.db').resolve():
                raise ValueError('Index transaction requires the owned search cache')
        db.set_progress_handler(lambda: int(time.monotonic()>deadline),1000)
        db.execute('SAVEPOINT index_build')
        try:
            ensure_relation_indexes(db)
            db.execute('DELETE FROM search_fts')
            db.execute('DELETE FROM search_document')
            db.execute('DELETE FROM relation_projection')
            for adapter in adapters:
                options={'projected':True} if isinstance(adapter,CoreAdapter) else {}
                for record in adapter._records(deadline=deadline,max_bytes=policy.index_bytes,**options):
                    if time.monotonic()>deadline:
                        raise TimeoutError('BOOTSTRAP_TIMEOUT')
                    address=encoded(record['ref'])
                    body=encoded(record)
                    text=record.get('text',record.get('body',''))
                    if not isinstance(text,str):
                        text=encoded(text)
                    size+=len(body.encode())+len(text.encode())+len(address.encode())
                    if size>policy.index_bytes:
                        raise ValueError('INDEX_LIMIT')
                    db.execute('INSERT INTO search_document VALUES(?,?,?,?)',(address,generation,body,text))
                    db.execute('INSERT INTO search_fts(address,text) VALUES(?,?)',(address,text))
                    for relation in record.get('relations',[]):
                        size+=len(encoded(relation).encode())
                        if size>policy.index_bytes:
                            raise ValueError('INDEX_LIMIT')
                        metadata=relation.get('qualification',{})
                        if decoder_version != 'lumen-research-1':
                            metadata={'schema':'LUMEN-RELATION-METADATA-2','qualification':metadata,'origin':relation.get('origin')}
                        db.execute('INSERT INTO relation_projection(generation,source,target,label,qualification) VALUES(?,?,?,?,?)',
                                   (generation,encoded(relation['source']),encoded(relation['target']),relation['label'],encoded(metadata)))
            # Include SQLite/FTS shadow pages, not merely human text payloads.
            db.execute("INSERT INTO search_fts(search_fts) VALUES('optimize')")
            footprint=index_footprint(db)
            if footprint>policy.index_bytes:
                raise ValueError('INDEX_LIMIT')
            db.execute("INSERT INTO search_fts(search_fts,rank) VALUES('integrity-check',1)")
            checksum=index_digest(db,deadline)
            if retained_publication and checksum!=retained_publication['projection_sha256']:
                raise ValueError('INDEX_CORRUPT: retained generation reconstruction differs')
            journal._event(db,'INDEX_PUBLISHED',{'generation':generation,'vector':views.vector_id,'bytes':size,'sqlite_bytes':footprint,
                                               'projection_sha256':checksum,'normalization':'unicode61 literal OR terms'})
            db.execute('RELEASE index_build')
        except BaseException:
            db.set_progress_handler(None,0)
            # SQLite interruption can roll back the complete transaction,
            # including its savepoints. Never mask that original failure.
            if db.in_transaction:
                db.execute('ROLLBACK TO index_build')
                db.execute('RELEASE index_build')
            raise
        finally:
            db.set_progress_handler(None,0)
    return generation

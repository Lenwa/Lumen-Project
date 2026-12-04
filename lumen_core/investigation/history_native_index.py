"""Versioned compact HISTORY projection in the existing owned cache."""
import hashlib,json,time
from .history_native import history_connection
from .journal import encoded
from .adapters.history_native import project_event,bind_record


def native_digest(db,head,deadline,revision=None):
    result=hashlib.sha256()
    queries=(('history_base','SELECT * FROM history_base WHERE sequence_no<=? ORDER BY event_id'),
             ('history_version','SELECT * FROM history_version WHERE head<=? AND revision<=? ORDER BY id'),
             ('history_fts','SELECT f.rowid,f.address,f.text FROM history_fts f JOIN history_version v ON v.id=f.rowid WHERE v.head<=? AND v.revision<=? ORDER BY f.rowid'))
    for name,sql in queries:
        for row in db.execute(sql,(head,) if name=='history_base' else (head,revision if revision is not None else 9223372036854775807)):
            if time.monotonic()>deadline:raise TimeoutError('Compact History verification deadline')
            result.update(encoded({'table':name,'row':list(row)}).encode());result.update(b'\n')
    return result.hexdigest()


def publish_history_index(journal,views,*,transaction,source_config=None,policy=None):
    policy=policy or journal.policy
    db=transaction;deadline=time.monotonic()+policy.bootstrap_seconds
    if journal.active_attempt:deadline=min(deadline,journal.active_attempt['deadline'])
    if not db.in_transaction:raise ValueError('Native publication requires atomic transaction')
    for sql in (
        'CREATE TABLE IF NOT EXISTS search_cache.history_base(event_id TEXT PRIMARY KEY,sequence_no INTEGER NOT NULL,record TEXT NOT NULL,body TEXT NOT NULL) STRICT',
        'CREATE TABLE IF NOT EXISTS search_cache.history_version(id INTEGER PRIMARY KEY,event_id TEXT NOT NULL,head INTEGER NOT NULL,record TEXT NOT NULL,text TEXT NOT NULL,revision INTEGER NOT NULL) STRICT',
        'CREATE INDEX IF NOT EXISTS search_cache.history_version_lookup ON history_version(event_id,head DESC,id DESC)'):
        db.execute(sql)
    from .native_fts import create_history_fts,migrate_history_fts
    create_history_fts(db)
    head=json.loads(views.manifest_bytes)['stores'][0]['head'];cut=head['sequence_no'] if head else 0
    revision=db.execute("SELECT coalesce(max(json_extract(payload,'$.projection_revision')),0)+1 FROM journal_entry WHERE kind='INDEX_PUBLISHED'").fetchone()[0]
    prior=db.execute("SELECT payload FROM journal_entry WHERE kind='INDEX_PUBLISHED' AND json_extract(payload,'$.backend')='HISTORY_NATIVE_1' ORDER BY sequence DESC LIMIT 1").fetchone()
    previous=0
    if prior:
        prior=json.loads(prior[0]);previous=prior['head_sequence']
        if native_digest(db,previous,deadline,prior['projection_revision'])!=prior['projection_sha256']:
            raise ValueError('INDEX_CORRUPT: prior History publication mismatch')
        db.execute("INSERT INTO history_fts(history_fts,rank) VALUES('integrity-check',1)")
        migrate_history_fts(journal,db,prior,deadline)
    count_existing,maximum=db.execute('SELECT count(*),coalesce(max(sequence_no),0) FROM history_base').fetchone()
    if (count_existing,maximum)!=(previous,previous):raise ValueError('INDEX_CORRUPT: unpublished or incomplete History prefix')
    if db.execute('SELECT count(*) FROM history_version WHERE head>? OR revision>?',(previous,prior['projection_revision'] if prior else 0)).fetchone()[0]:
        raise ValueError('INDEX_CORRUPT: unpublished History projection')
    if previous>cut:
        raise ValueError('Native publication cannot replace a newer retained prefix')
    count=0;records=[];bodies={}
    # Reuse records decoded for this publication. Only older base rows need
    # loading; newly admitted rows must not be written and immediately decoded.
    if previous:
        for row in db.execute('SELECT event_id,record,body FROM history_base WHERE sequence_no<=? ORDER BY event_id',(previous,)):
            records.append(json.loads(row[1]));bodies[row[0]]=json.loads(row[2])
    from .history_native import authorized_source_config
    with history_connection(views,source_config or authorized_source_config(journal,views),deadline) as source:
        for row in source.execute('SELECT * FROM archive_event WHERE sequence_no>? AND sequence_no<=? ORDER BY sequence_no',(previous,cut)):
            if time.monotonic()>deadline:raise TimeoutError('Native delta indexing deadline')
            raw=dict(row)
            if raw['exact_bytes'] is None or raw['exact_bytes'].decode('utf-8')!=raw['payload_json']:raise ValueError('History exact bytes differ from payload')
            record,body=project_event(raw,views)
            db.execute('INSERT INTO history_base VALUES(?,?,?,?)',(raw['event_id'],raw['sequence_no'],encoded(record),encoded(body)));count+=1
            records.append(record);bodies[raw['event_id']]=body
    from ..event_dates import update_dates
    update_dates(db,cut,str(journal.config.core_path))
    # Relationships can gain targets or become ambiguous. Reproject compact
    # metadata, not source envelopes; persist only changed derived records.
    records.sort(key=lambda r:r['ref']['object_id'])
    bodies={r['ref']['object_id']:bodies[r['ref']['object_id']] for r in records}
    addresses={r['ref']['object_id']:r['ref'] for r in records}
    for r in records:
        for edge in r['relations']:
            edge['target']=addresses.get(edge['target']['object_id'],edge['target'])
    from .salience import project_temporal_links
    from .navigation import project
    project_temporal_links(records,bodies);project(records,bodies,views,deadline)
    changed=0;size=0
    for record in records:
        text=record['text'];ident=record['ref']['object_id'];raw=encoded(record)
        size+=len(raw.encode())
        last=db.execute('SELECT record FROM history_version WHERE event_id=? ORDER BY head DESC,id DESC LIMIT 1',(ident,)).fetchone()
        if last and last[0]==raw:continue
        cursor=db.execute('INSERT INTO history_version(event_id,head,record,text,revision) VALUES(?,?,?,?,?)',(ident,cut,raw,text,revision))
        db.execute('INSERT INTO history_fts(rowid,address,text) VALUES(?,?,?)',(cursor.lastrowid,ident,text));changed+=1
    footprint=db.execute("SELECT coalesce(sum(pgsize),0) FROM dbstat('search_cache') WHERE name LIKE 'history_%'").fetchone()[0]
    if footprint>policy.index_bytes:raise ValueError('INDEX_LIMIT')
    db.execute("INSERT INTO history_fts(history_fts,rank) VALUES('integrity-check',1)")
    publication={'backend':'HISTORY_NATIVE_1','generation':views.vector_id,'vector':views.vector_id,
                 'head_sequence':cut,'projection_revision':revision,'bytes':size,'sqlite_bytes':footprint,
                 'admitted_rows_processed':count,'derived_rows_changed':changed,
                 'projection_sha256':native_digest(db,cut,deadline,revision),'normalization':'unicode61 literal OR terms'}
    journal._event(db,'INDEX_PUBLISHED',publication)
    return publication


class NativeQueryConnection:
    """SQL compatibility for the existing bounded orientation/ranking code."""
    def __init__(self,db,views):self.db,self.views=db,views
    def execute(self,sql,args=()):
        # Native lexical windows use exact-address ordering. Corpus statistics
        # from later admissions must never alter a retained cursor's ordering.
        sql=sql.replace('ORDER BY bm25(search_fts),d.address','ORDER BY d.address')
        if 'SELECT highlight(search_fts' in sql and 'AND address=?' in sql:
            # FTS5 can treat rowid=NULL from an empty scalar subquery as an
            # unconstrained MATCH. IN preserves an empty endpoint selection.
            sql=sql.replace('AND address=?','AND rowid IN (SELECT fts_rowid FROM search_document WHERE address=?)')
        from .native_lookup import BoundDocumentCursor,exact_endpoint_query
        sql,args=exact_endpoint_query(sql,args)
        sql=sql.replace('d.address=f.address','d.fts_rowid=f.rowid')
        sql=sql.replace('f.address,f.text','d.address,f.text')
        sql=sql.replace('search_fts','history_fts')
        return BoundDocumentCursor(self.db.execute(sql,args),self.views)
    def set_progress_handler(self,*args):return self.db.set_progress_handler(*args)


def query_views(db,views,*,checksums=None,deadline=float('inf')):
    """Prepare once per verified cache token; retain only one disposable view."""
    from .cache_verification import RowChecksums
    head=json.loads(views.manifest_bytes)['stores'][0]['head'];cut=head['sequence_no'] if head else 0
    generation=views.vector_id
    db.execute('DROP VIEW IF EXISTS temp.search_document')
    db.execute('DROP VIEW IF EXISTS temp.relation_projection')
    if checksums is None:
        revision=json.loads(db.execute("SELECT payload FROM journal_entry WHERE kind='INDEX_PUBLISHED' AND json_extract(payload,'$.vector')=? ORDER BY sequence DESC LIMIT 1",(generation,)).fetchone()[0])['projection_revision']
        db.execute('CREATE TABLE IF NOT EXISTS search_cache.native_prepared_lookup(address TEXT PRIMARY KEY,generation TEXT,event_id TEXT,version_id INTEGER) STRICT')
        db.execute('CREATE TABLE IF NOT EXISTS search_cache.native_prepared_relation(id INTEGER PRIMARY KEY,generation TEXT,source TEXT,target TEXT,label TEXT,qualification TEXT) STRICT')
        db.execute('CREATE INDEX IF NOT EXISTS search_cache.native_prepared_source ON native_prepared_relation(generation,source)')
        db.execute('CREATE INDEX IF NOT EXISTS search_cache.native_prepared_target ON native_prepared_relation(generation,target)')
        db.execute('DELETE FROM search_cache.native_prepared_lookup')
        db.execute('DELETE FROM search_cache.native_prepared_relation')
        sql='SELECT id,event_id,record FROM history_version v WHERE head<=? AND revision<=? AND id=(SELECT id FROM history_version w WHERE w.event_id=v.event_id AND w.head<=? AND w.revision<=? ORDER BY revision DESC,id DESC LIMIT 1) ORDER BY event_id'
        for source in db.execute(sql,(cut,revision,cut,revision)):
            ref=bind_record(json.loads(source[2])['ref'],views)
            db.execute('INSERT INTO search_cache.native_prepared_lookup VALUES(?,?,?,?)',(encoded(ref),generation,source[1],source[0]))
        # Remove only the obsolete disposable copy. Publication/version rows
        # and every retained Journal receipt remain unchanged, atomically.
        db.execute('DROP TABLE IF EXISTS search_cache.native_prepared_document')
    db.execute('CREATE TEMP VIEW search_document AS SELECT p.address,p.generation,v.record,v.text,p.event_id,p.version_id AS fts_rowid FROM search_cache.native_prepared_lookup p JOIN search_cache.history_version v ON v.id=p.version_id AND v.event_id=p.event_id')
    db.execute('CREATE TEMP VIEW relation_projection AS SELECT * FROM search_cache.native_prepared_relation')
    query=NativeQueryConnection(db,views)
    if checksums is None:
        checksums=RowChecksums()
        from .native_preparation import PreparationDigest
        prepared=PreparationDigest(deadline)
        # Preserve the legacy relation ordinal order used by retained cursors.
        for row in query.execute('SELECT address,generation,record,text,event_id,fts_rowid FROM search_document ORDER BY address'):
            document=row[:4]
            payload=prepared.add('search_document',document)
            prepared.add('native_prepared_lookup',(row[0],row[1],row[4],row[5]))
            checksums.add('search_document',document,payload)
            fts=(row[0],row[3]);checksums.add('search_fts',fts,encoded({'table':'search_fts','row':list(fts)}).encode())
            record=json.loads(row[2])
            for edge in record.get('relations',[]):
                db.execute('INSERT INTO search_cache.native_prepared_relation(generation,source,target,label,qualification) VALUES(?,?,?,?,?)',
                           (generation,encoded(edge['source']),encoded(edge['target']),edge['label'],encoded({'schema':'LUMEN-RELATION-METADATA-2','qualification':edge['qualification'],'origin':edge['origin']})))
        for row in db.execute('SELECT * FROM search_cache.native_prepared_relation ORDER BY id'):
            checksums.add('relation_projection',row,prepared.add('relation_projection',row))
        checksums.prepared_sha256=prepared.hexdigest()
    return query,checksums

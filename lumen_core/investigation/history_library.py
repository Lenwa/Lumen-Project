"""Read an operator-published native library. No indexing or repair operations.

A library is an existing native publication directory (journal.db and
search-cache.db). Its publication receipt and version rows are produced outside
investigations. Readers retain that receipt, head and projection revision.
"""
from contextlib import closing,contextmanager,nullcontext
from datetime import datetime,timezone
import json,sqlite3,time
from pathlib import Path
from .journal import encoded,digest,plain,view_descriptor
from .contracts import CompletedViews,ViewBinding
from .paths import open_checked,hold_directory,within_roots,local_path
from .views import canonical,_write_new,DECODER_VERSION

class LibraryGenerationUnavailable(ValueError):pass


BOUND_KINDS="('INDEX_PUBLISHED','LIBRARY_BOUND')"


def publication(db,vector):
    row=db.execute("SELECT payload FROM journal_entry WHERE kind IN "+BOUND_KINDS+
        " AND json_extract(payload,'$.vector')=? ORDER BY sequence DESC LIMIT 1",(vector,)).fetchone()
    if row is None:raise ValueError('LIBRARY_UNAVAILABLE: no retained publication; operator maintenance required')
    return json.loads(row[0])


@contextmanager
def _read(path,roots,identity=None):
    with open_checked(path,mode='sqlite_shared',roots=roots,expected_identity=identity) as file:
        with closing(sqlite3.connect(file.path.as_uri()+'?mode=ro',uri=True,timeout=3)) as db:
            db.row_factory=sqlite3.Row;db.execute('PRAGMA query_only=ON');db.execute('BEGIN')
            yield db,file
            file.verify()


def published_library(config,library_directory):
    """Read the bounded publication receipt; do not audit index contents."""
    root=within_roots(local_path(library_directory),config.approved_roots)
    try:
        with _read(root/'journal.db',config.approved_roots) as (db,file):
            row=db.execute("SELECT sequence,payload FROM journal_entry WHERE kind='INDEX_PUBLISHED' AND json_extract(payload,'$.backend')='HISTORY_NATIVE_1' ORDER BY sequence DESC LIMIT 1").fetchone()
            if row is None:raise ValueError('LIBRARY_UNAVAILABLE: no native publication')
            published=json.loads(row['payload']);vector=published['vector']
            descriptor=db.execute("SELECT json_extract(payload,'$.views') FROM journal_entry WHERE kind='CREATED' AND json_extract(payload,'$.views.vector_id')=? UNION ALL SELECT json_extract(payload,'$.current') FROM journal_entry WHERE kind='VIEWS_REFRESHED' AND json_extract(payload,'$.current.vector_id')=? LIMIT 1",(vector,vector)).fetchone()
            if descriptor is None:raise ValueError('LIBRARY_UNAVAILABLE: publication view is not retained')
            descriptor=json.loads(descriptor[0])
            manifest_path=within_roots(local_path(descriptor['directory']),config.approved_roots)/'manifest.json'
            with open_checked(manifest_path,mode='rb',roots=config.approved_roots) as manifest_file:
                raw=manifest_file.file.read(1024*1024+1)
            if len(raw)>1024*1024 or digest(raw)!=vector:raise ValueError('LIBRARY_UNAVAILABLE: publication manifest differs')
            value=json.loads(raw);store=value['stores'][0]
            if (value.get('backend')!='HISTORY_NATIVE_1' or value['scope']!=config.scope
                    or value['selection']['core_tables']!=plain(config.selection)['core_tables'] or len(value['stores'])!=1
                    or (config.workspace_path is None and value['selection']!=plain(config.selection))
                    or store['store_id']!=config.core_domain_id
                    or value['source']['identity']!=config.core_file_identity
                    or Path(value['source']['path'])!=config.core_path
                    or published['head_sequence']!=(store['head']['sequence_no'] if store['head'] else 0)):
                raise ValueError('LIBRARY_SCOPE: publication differs from configured HISTORY')
            cache=root/'search-cache.db'
            with open_checked(cache,mode='sqlite_shared',roots=config.approved_roots) as cache_file:
                library={'directory':str(root),'path':str(cache),'identity':cache_file.identity,
                    'publisher_identity':file.identity,'publication_sequence':row['sequence'],
                    'publication_sha256':digest(row['payload'].encode()),'publication':published,
                    'publisher_view_id':store['view_id']}
    except OSError as exc:
        raise ValueError('LIBRARY_UNAVAILABLE: publish the library separately; investigation will not rebuild it') from exc
    return value,library,manifest_path


def capture_library(config,directory,library_directory,*,previous_views=None):
    """Pin the published library, not the live unindexed database head."""
    value,library,manifest_path=published_library(config,library_directory)
    store=value['stores'][0]
    if value.get('decoder_version')!=DECODER_VERSION:
        raise ValueError('LIBRARY_UNAVAILABLE: operator must publish a compatible decoder')
    directory=Path(directory)
    if not directory.is_relative_to(config.output_parent):raise ValueError('Library view outside output authority')
    stamp=datetime.now(timezone.utc).isoformat()
    store=dict(store,view_id='history-'+digest(canonical([store['view_id'],library]))[:24],acquired_at=stamp)
    frozen=value.get('frozen_core')
    if previous_views:
        old=json.loads(previous_views.manifest_bytes)
        frozen=old.get('frozen_core') if old.get('backend')=='HISTORY_NATIVE_1' else view_descriptor(previous_views)
    stores=[store]
    if config.workspace_path is not None:
        from .workspace_native import capture_workspace
        stores.append(capture_workspace(config,stamp))
    value=dict(value,stores=stores,library=library,frozen_core=frozen,selection=plain(config.selection),
        acquisition_qualification='OPERATOR_PUBLISHED_LIBRARY; RETAINED_HEAD_AND_PROJECTION_REVISION; NO_LIBRARY_AUDIT')
    with hold_directory(directory.parent,roots=config.approved_roots):
        directory.mkdir(exist_ok=False)
        if value.get('navigation'):
            from .navigation import retained_bytes
            _write_new(directory/'navigation.json',retained_bytes(manifest_path.parent,value['navigation']),directory)
            with open_checked(directory/'navigation.json',mode='rb',roots=(directory,)) as copied:
                value=dict(value,navigation=dict(value['navigation'],
                    publisher_file_identity=value['navigation']['file_identity'],file_identity=copied.identity))
        raw=canonical(value)
        if len(raw)>1024*1024:raise ValueError('RETAINED_MANIFEST_LIMIT: narrow the selected Workspace notes')
        vector=digest(raw)
        _write_new(directory/'manifest.json',raw,directory)
    return CompletedViews(directory,vector,raw,tuple(ViewBinding(s['view_id'],s['store_kind'],s['store_id'],s['schema_version'],s['acquired_at'],vector) for s in stores))


def bind_library(journal,views,*,transaction=None):
    """Record the selected publication; never prepare or rebuild any index."""
    value=json.loads(views.manifest_bytes);library=value.get('library')
    if library is None:
        with journal.connection() as db:return publication(db,views.vector_id)
    if transaction is None:
        from .search_cache import ensure_cache
        ensure_cache(journal)  # Small per-run disposable cache, never a library copy.
    with (journal.connection(True) if transaction is None else nullcontext(transaction)) as db:
        row=db.execute("SELECT payload FROM journal_entry WHERE kind='LIBRARY_BOUND' AND json_extract(payload,'$.vector')=? ORDER BY sequence DESC LIMIT 1",(views.vector_id,)).fetchone()
        if row:return json.loads(row[0])
        result=dict(library['publication'],backend='HISTORY_LIBRARY_READER_1',generation=views.vector_id,
            vector=views.vector_id,library=library,qualification='PUBLISHED_INDEX_REUSED; NOT_BUILT_OR_AUDITED_BY_CONTROLLER')
        journal._event(db,'LIBRARY_BOUND',result)
        return result


def _literal(value):return "'"+str(value).replace("'","''")+"'"


class ReturnedRows:
    """Check returned routing/content consistency, without scanning the corpus."""
    def __init__(self,db,generation):self.db,self.generation=db,generation
    def alias_count(self,generation,alias):
        return self.db.execute("SELECT count(*) FROM search_document WHERE generation=? AND EXISTS (SELECT 1 FROM json_each(record,'$.identity_aliases') WHERE value=?)",(generation,alias)).fetchone()[0]
    def check(self,table,row):
        if table=='search_document':
            record=json.loads(row[2])
            text=record.get('text',record.get('body',''))
            if not isinstance(text,str):text=encoded(text)
            if row[1]!=self.generation or encoded(record['ref'])!=row[0] or text!=row[3]:
                raise ValueError('LIBRARY_CONTENT_MISMATCH: returned document route/text differs')
            self.document=(row[0],row[3])
        elif table=='search_fts':
            if tuple(row)!=getattr(self,'document',None):
                raise ValueError('LIBRARY_CONTENT_MISMATCH: returned FTS route/text differs')
        elif table=='relation_projection':
            if row[1]!=self.generation:raise ValueError('LIBRARY_CONTENT_MISMATCH: relationship view differs')
            json.loads(row[2]);json.loads(row[3]);json.loads(row[5])


@contextmanager
def connection(journal,views,deadline,event_date_filter=None):
    """One read transaction; TEMP SQL views route existing versions, no copies."""
    value=json.loads(views.manifest_bytes);library=value.get('library')
    with journal.connection(index=library is None) as db:
        db.set_progress_handler(lambda:int(time.monotonic()>deadline),1000)
        if library:
            from .history_native import authorized_source_config
            roots=authorized_source_config(journal,views).approved_roots
            path=within_roots(local_path(library['path']),roots)
            expected_root=within_roots(local_path(library['directory']),roots)
            if path!=expected_root/'search-cache.db':raise ValueError('LIBRARY_SCOPE: cache route differs')
            with open_checked(path,mode='sqlite_shared',roots=roots,expected_identity=library['identity']) as checked:
                with open_checked(expected_root/'journal.db',mode='sqlite_shared',roots=roots,expected_identity=library['publisher_identity']):
                    db.execute('ATTACH DATABASE ? AS library',(path.as_uri()+'?mode=ro',))
                    db.execute('ATTACH DATABASE ? AS library_receipts',((expected_root/'journal.db').as_uri()+'?mode=ro',))
                    # Hold the publisher read lock in this same transaction as
                    # cache reads. An atomic publication cannot change its
                    # prepared rows between metadata selection and retrieval.
                    receipt=db.execute("SELECT payload FROM library_receipts.journal_entry WHERE kind='INDEX_PUBLISHED' AND sequence=?",(library['publication_sequence'],)).fetchone()
                    if receipt is None or digest(receipt[0].encode())!=library['publication_sha256']:
                        raise ValueError('LIBRARY_UNAVAILABLE: retained publication receipt missing')
                    prep=db.execute("SELECT payload FROM library_receipts.journal_entry WHERE kind='NATIVE_PREPARED' ORDER BY sequence DESC LIMIT 1").fetchone()
                    from .retained_relations import receipt
                    yield _queries(db,views,publication(db,views.vector_id),preparation=json.loads(prep[0]) if prep else {},
                        relationships=receipt(db,'library_receipts.journal_entry'),event_date_filter=event_date_filter)
                checked.verify()
        else:
            from .retained_relations import receipt
            yield _queries(db,views,publication(db,views.vector_id),relationships=receipt(db),event_date_filter=event_date_filter)


def _queries(db,views,published,*,preparation=None,relationships=None,event_date_filter=None):
    """Query existing FTS/documents/edges at this publication's revision."""
    from .history_native_index import NativeQueryConnection
    generation=_literal(views.vector_id);view=_literal('"view_id":'+encoded(views.bindings[0].view_id))
    cut=published['head_sequence'];revision=published['projection_revision']
    if type(cut) is not int or type(revision) is not int or cut<0 or revision<1:raise ValueError('LIBRARY_UNAVAILABLE: publication boundary invalid')
    rebind=lambda expression:'replace('+expression+',\'"view_id":"history-content"\','+view+')'
    db.execute('CREATE TEMP VIEW search_document AS SELECT '+rebind("json_extract(v.record,'$.ref')")+
        ' AS address,'+generation+' AS generation,v.record,v.text,v.event_id,v.id AS fts_rowid FROM history_version v WHERE v.head<='+str(cut)+' AND v.revision<='+str(revision)+
        ' AND v.id=(SELECT w.id FROM history_version w WHERE w.event_id=v.event_id AND w.head<='+str(cut)+' AND w.revision<='+str(revision)+' ORDER BY w.revision DESC,w.id DESC LIMIT 1)')
    if event_date_filter is not None:
        from ..event_dates import require_dates,date_predicate
        require_dates(db,cut)
        predicate,args=date_predicate(*event_date_filter)
        # Values are validated ISO dates/status enums, quoted by the existing SQL literal helper.
        for arg in args:predicate=predicate.replace('?',_literal(arg),1)
        definition=db.execute("SELECT sql FROM sqlite_temp_master WHERE name='search_document'").fetchone()[0]
        db.execute('DROP VIEW temp.search_document')
        db.execute(definition.replace('CREATE VIEW','CREATE TEMP VIEW',1)+' AND v.event_id IN (SELECT event_id FROM history_event_date WHERE '+predicate+' AND sequence_no<='+str(cut)+')')
    # Relationships are already present in the published version JSON. SQL
    # selects them; it does not reproject, infer, persist or repair a graph.
    library=json.loads(views.manifest_bytes).get('library')
    original=library['publication'] if library else published
    publisher_view=library['publisher_view_id'] if library else views.bindings[0].view_id
    if preparation is None:
        row=db.execute("SELECT payload FROM journal_entry WHERE kind='NATIVE_PREPARED' ORDER BY sequence DESC LIMIT 1").fetchone()
        preparation=json.loads(row[0]) if row else {}
    matching=(preparation.get('vector')==original['vector'] and
        all(preparation.get(k)==original.get(k) for k in ('projection_revision','projection_sha256','head_sequence')))
    try:
        prepared=matching and db.execute('SELECT 1 FROM native_prepared_lookup WHERE generation=? LIMIT 1',(original['generation'],)).fetchone()
    except sqlite3.OperationalError as exc:
        if 'no such table' not in str(exc):raise
        prepared=None
    if prepared:
        db.execute('CREATE TEMP VIEW relation_projection AS SELECT id,'+generation+' AS generation,source,target,label,qualification FROM native_prepared_relation WHERE generation='+_literal(original['generation']))
    elif relationships:
        from .retained_relations import ready,query_view
        if ready(db,published,relationships):
            query_view(db,views.vector_id,cut,revision)
            publisher_view='history-content'
        else:relationships=None
    if not prepared and not relationships:
        # Old publication rows remain readable when an older library writer
        # retained versions but only kept one prepared relationship generation.
        # Preserve its original edge order for exact retained cursors.
        db.execute('CREATE TEMP VIEW relation_projection AS SELECT row_number() OVER (ORDER BY d.address,CAST(e.key AS INTEGER)) AS id,d.generation,'+
            rebind("json_extract(e.value,'$.source')")+' AS source,'+rebind("json_extract(e.value,'$.target')")+' AS target,'+
            "json_extract(e.value,'$.label') AS label,"+rebind("json_object('schema','LUMEN-RELATION-METADATA-2','qualification',json_extract(e.value,'$.qualification'),'origin',json_extract(e.value,'$.origin'))")+
            " AS qualification FROM search_document d,json_each(d.record,'$.relations') e")
    db.execute('PRAGMA query_only=ON')
    query=NativeQueryConnection(db,views)
    if prepared or relationships:query=RelationshipConnection(query,publisher_view,views.bindings[0].view_id)
    return query,ReturnedRows(query,views.vector_id)


class RelationshipConnection:
    """Keep endpoint predicates on the published physical relationship index."""
    def __init__(self,db,published,current):
        self.db=db;self.published='"view_id":'+encoded(published);self.current='"view_id":'+encoded(current)
    def execute(self,sql,args=()):
        if 'relation_projection' not in sql:return self.db.execute(sql,args)
        args=tuple(arg.replace(self.current,self.published) if isinstance(arg,str) else arg for arg in args)
        return RelationshipCursor(self.db.execute(sql,args),self.published,self.current)
    def set_progress_handler(self,*args):return self.db.set_progress_handler(*args)


class RelationshipCursor:
    def __init__(self,cursor,published,current):
        self.cursor,self.published,self.current=cursor,published,current
        self.columns=tuple(i for i,c in enumerate(cursor.description or ()) if c[0] in ('source','target','qualification'))
    def _bind(self,row):
        if row is None:return None
        result=list(row)
        for i in self.columns:
            if isinstance(result[i],str):result[i]=result[i].replace(self.published,self.current)
        return tuple(result)
    def __iter__(self):
        for row in self.cursor:yield self._bind(row)
    def fetchone(self):return self._bind(self.cursor.fetchone())
    def fetchall(self):return list(self)
    def __getattr__(self,name):return getattr(self.cursor,name)

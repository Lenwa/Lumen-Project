"""Head-pinned read-only HISTORY routes; legacy snapshots remain independent."""
from contextlib import closing,contextmanager
from datetime import datetime,timezone
import hashlib,json,re,sqlite3,time
from pathlib import Path
from .contracts import CompletedViews,ViewBinding,require_history_only
from .journal import plain,view_descriptor
from .paths import open_checked,hold_directory
from .views import canonical,_write_new,DECODER_VERSION


def is_history_native(views):
    return json.loads(views.manifest_bytes).get('backend')=='HISTORY_NATIVE_1'


def authorized_source_config(journal,views):
    """Use the immutable refresh authority for this vector, never manifest roots alone."""
    from .contracts import config_from_dict
    with journal.connection() as db:
        row=db.execute("SELECT payload FROM journal_entry WHERE kind='VIEWS_REFRESHED' AND json_extract(payload,'$.current.vector_id')=? ORDER BY sequence DESC LIMIT 1",(views.vector_id,)).fetchone()
    if row:
        config=config_from_dict(json.loads(row[0])['source_config'],validate_paths=False)
        from .history_status import require_same_history_scope
        require_same_history_scope(journal.config,config)
        return config
    return journal.config


def _head(db):
    row=db.execute('SELECT event_id,sequence_no,event_hash,exact_bytes FROM archive_event ORDER BY sequence_no DESC LIMIT 1').fetchone()
    if row is None:return None
    if not isinstance(row[2],str) or re.fullmatch('[0-9a-f]{64}',row[2]) is None or row[3] is None:
        raise ValueError('HISTORY_HEAD: admitted hash/bytes required')
    return {'event_id':row[0],'sequence_no':row[1],'event_hash':row[2],'exact_sha256':hashlib.sha256(row[3]).hexdigest()}


@contextmanager
def _source(path,identity,roots,deadline):
    if time.monotonic()>deadline:raise TimeoutError('History read deadline')
    with open_checked(Path(path),mode='sqlite_shared',roots=tuple(Path(p) for p in roots),expected_identity=identity) as file:
        with closing(sqlite3.connect(file.path.as_uri()+'?mode=ro',uri=True,timeout=1)) as db:
            db.row_factory=sqlite3.Row;db.execute('PRAGMA query_only=ON')
            db.set_progress_handler(lambda:int(time.monotonic()>deadline),1000);db.execute('BEGIN')
            # Database/schema health belongs to operator maintenance. Retrieval
            # checks its retained head and requested evidence, not the library.
            yield db
            file.verify()


def capture_history_boundary(config,directory,*,previous_views=None,deadline=None,navigation_bundle=None):
    require_history_only(config);deadline=deadline or time.monotonic()+config.policy.bootstrap_seconds
    if 'archive_event' not in config.selection['core_tables']:raise ValueError('Native History requires selected admitted domain')
    directory=Path(directory)
    if not directory.is_relative_to(config.output_parent):raise ValueError('History boundary outside output authority')
    with hold_directory(directory.parent,roots=config.approved_roots):
        directory.mkdir(exist_ok=False)
        _write_new(directory/'acquisition.json',canonical({'state':'ACQUISITION_INCOMPLETE','scope':config.scope}),directory)
        with _source(config.core_path,config.core_file_identity,config.approved_roots,deadline) as db:
            head=_head(db);count=db.execute('SELECT count(*) FROM archive_event').fetchone()[0]
            first=db.execute('SELECT min(sequence_no) FROM archive_event').fetchone()[0]
            if head and (count!=head['sequence_no'] or first!=1):raise ValueError('HISTORY_HEAD: noncontiguous admitted prefix')
            if previous_views:
                old=next(s for s in json.loads(previous_views.manifest_bytes)['stores'] if s['store_kind']=='CORE')['head']
                if old:
                    row=db.execute('SELECT event_id,event_hash FROM archive_event WHERE sequence_no=?',(old['sequence_no'],)).fetchone()
                    if row is None or tuple(row)!=(old['event_id'],old['event_hash']):raise ValueError('REFRESH_LINEAGE')
        frozen=None
        if previous_views:
            manifest=json.loads(previous_views.manifest_bytes)
            frozen=manifest.get('frozen_core') if is_history_native(previous_views) else view_descriptor(previous_views)
        stamp=datetime.now(timezone.utc).isoformat()
        navigation=None
        if navigation_bundle:
            from .navigation import capture
            navigation=capture(config,navigation_bundle,directory,deadline)
        source={'path':str(config.core_path),'identity':config.core_file_identity,'roots':[str(p) for p in config.approved_roots]}
        boundary=hashlib.sha256(canonical([source['identity'],head,config.scope,plain(config.selection),DECODER_VERSION,navigation['sha256'] if navigation else None])).hexdigest()
        store={'store_kind':'CORE','store_id':config.core_domain_id,'schema_version':'0.2.0','view_id':'history-'+boundary[:24],
               'acquired_at':stamp,'head':head,'history_record_count':count,'source_identity':source['identity'],
               'source_sha256':boundary,'sha256':boundary,'file':None,'file_identity':source['identity']}
        value={'schema':2,'backend':'HISTORY_NATIVE_1','decoder_version':DECODER_VERSION,'scope':config.scope,
               'selection':plain(config.selection),'stores':[store],'source':source,'frozen_core':frozen,
               'acquisition_qualification':'IMMUTABLE_HISTORY_PREFIX; MUTABLE_CORE_REMAINS_FROZEN'}
        if navigation:value['navigation']=navigation
        raw=canonical(value);vector=hashlib.sha256(raw).hexdigest()
        _write_new(directory/'manifest.json',raw,directory)
        views=CompletedViews(directory,vector,raw,(ViewBinding(store['view_id'],'CORE',store['store_id'],'0.2.0',stamp,vector),))
        verify_history_boundary(views,deadline)
        return views


def verify_history_boundary(views,deadline=None):
    deadline=deadline or time.monotonic()+10
    value=json.loads(views.manifest_bytes)
    if value.get('schema')!=2 or value.get('backend')!='HISTORY_NATIVE_1' or value.get('decoder_version')!=DECODER_VERSION:raise ValueError('Unknown native History manifest')
    store=value['stores'][0]
    if len(value['stores']) not in (1,2) or store['store_kind']!='CORE' or store['file'] is not None:raise ValueError('Native History route invalid')
    if len(value['stores'])==2:
        from .workspace_native import verify_descriptor
        if value['stores'][1]['store_kind']!='WORKSPACE':raise ValueError('Native Workspace route invalid')
        verify_descriptor(value['stores'][1])
    expected=tuple(ViewBinding(s['view_id'],s['store_kind'],s['store_id'],s['schema_version'],s['acquired_at'],views.vector_id) for s in value['stores'])
    if views.bindings!=expected:raise ValueError('Native History binding mismatch')
    with history_connection(views,None,deadline):pass
    if value.get('navigation'):
        from .navigation import retained_bytes
        descriptor=value['navigation']
        legacy=bool(value.get('library')) and 'publisher_file_identity' not in descriptor
        retained_bytes(views.directory,descriptor,legacy_library_copy=legacy)


@contextmanager
def history_connection(views,config,deadline):
    value=json.loads(views.manifest_bytes);source=value['source'];store=value['stores'][0]
    if config:
        from .contracts import require_research_read_only
        require_research_read_only(config)
        if value['scope']!=config.scope or value['selection']!=plain(config.selection) or store['store_id']!=config.core_domain_id:
            raise ValueError('Native History expands configured scope')
        if not any(Path(source['path']).is_relative_to(r) for r in config.approved_roots):raise ValueError('History route outside approved roots')
        if Path(source['path'])!=config.core_path or source['identity']!=config.core_file_identity:raise ValueError('History source differs from approved authority')
    with _source(source['path'],source['identity'],source['roots'],deadline) as db:
        head=store['head']
        if head:
            row=db.execute('SELECT event_id,event_hash,exact_bytes FROM archive_event WHERE sequence_no=?',(head['sequence_no'],)).fetchone()
            if row is None or tuple(row[:2])!=(head['event_id'],head['event_hash']) or hashlib.sha256(row[2]).hexdigest()!=head['exact_sha256']:
                raise ValueError('HISTORY_HEAD: retained boundary changed')
        yield db


@contextmanager
def history_event_reader(views,config,*,deadline):
    """One verified source snapshot, owned only by the enclosing read context."""
    head=json.loads(views.manifest_bytes)['stores'][0]['head']
    with history_connection(views,config,deadline) as db:
        def read(event_id):
            if time.monotonic()>deadline:raise TimeoutError('History read deadline')
            row=db.execute('SELECT * FROM archive_event WHERE event_id=? AND sequence_no<=?',(event_id,head['sequence_no'] if head else 0)).fetchone()
            if row is None:return None
            value=dict(row)
            if value['exact_bytes'] is None or bytes(value['exact_bytes']).decode('utf-8')!=value['payload_json']:
                raise ValueError('History exact bytes differ from payload')
            return value
        yield read


def read_history_event(views,config,event_id,*,deadline):
    with history_event_reader(views,config,deadline=deadline) as read:
        return read(event_id)

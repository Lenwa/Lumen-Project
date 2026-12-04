"""Sealed, independent SQLite acquisitions; no live fallback on read."""
from contextlib import closing, contextmanager, ExitStack
from functools import lru_cache
from datetime import datetime, timezone
import hashlib
import base64
import json
import os
from pathlib import Path
import sqlite3
import time
from uuid import UUID

from .contracts import CompletedViews, ViewBinding
from .paths import open_checked, hold_directory
from ..database import check_schema, _schema_objects
from ..controller_storage import database_custody

DECODER_VERSION = 'lumen-research-4'
SUPPORTED_DECODERS = ('lumen-research-1','lumen-research-2','lumen-research-3',DECODER_VERSION)


def canonical(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(',', ':'), allow_nan=False).encode('utf-8')


def _sha(raw):
    return hashlib.sha256(raw).hexdigest()


def _file_sha(stream,deadline=None):
    digest = hashlib.sha256()
    while True:
        if deadline is not None and time.monotonic()>deadline:
            raise TimeoutError('Acquisition bootstrap deadline')
        block = stream.read(1024*1024)
        if not block:
            return digest.hexdigest()
        digest.update(block)


def __getattr__(name):
    if name == 'RouteGuard':
        from .adapters import RouteGuard
        return RouteGuard
    raise AttributeError(name)


def _workspace_validate(db, expected_uuid,deadline=None):
    from ..workspace_store import APP_ID, VERSION, REFERENCE_FIELDS, content_digest
    if db.execute('PRAGMA application_id').fetchone()[0] != APP_ID or db.execute('PRAGMA user_version').fetchone()[0] != VERSION:
        raise ValueError('Workspace schema identity mismatch')
    meta = dict(db.execute('SELECT key,value FROM workspace_schema_meta'))
    if meta.get('schema_version') != '1':
        raise ValueError('Workspace schema metadata mismatch')
    UUID(meta.get('store_id', ''))
    if meta['store_id'] != expected_uuid:
        raise ValueError('Workspace database identity mismatch')
    with closing(sqlite3.connect(':memory:')) as expected:
        expected.executescript((Path(__file__).resolve().parents[2]/'schema/workspace.sql').read_text(encoding='utf-8'))
        if _schema_objects(db) != _schema_objects(expected):
            raise ValueError('Workspace full schema mismatch')
    revisions = []
    for row in db.execute('SELECT * FROM workspace_note_revision ORDER BY note_id,revision_no'):
        if deadline is not None and time.monotonic()>deadline:
            raise TimeoutError('Workspace validation deadline')
        snapshot = dict(row)
        digest = snapshot.pop('content_sha256')
        refs = [{key: item[key] for key in (*sorted(REFERENCE_FIELDS), 'ordinal')}
                for item in db.execute('SELECT * FROM workspace_note_reference WHERE note_id=? AND revision_no=? ORDER BY ordinal', (row['note_id'],row['revision_no']))]
        if digest != content_digest(snapshot, refs):
            raise ValueError('Workspace canonical revision digest mismatch')
        revisions.append({'note_id':row['note_id'], 'revision':row['revision_no'], 'content_sha256':digest})
    return revisions


def _backup(path, destination, roots, expected_identity, deadline):
    # Immutable SQLite is safe only while native handles exclude changes to
    # both the main file and every existing WAL coordination file.
    with ExitStack() as custody:
        custody.enter_context(database_custody(path,roots=roots,expected_identity=expected_identity))
        checked=custody.enter_context(open_checked(path, mode='rb', roots=roots))
        if expected_identity is not None and checked.identity != expected_identity:
            raise ValueError('Source opened-file identity changed')
        header = checked.file.read(100)
        if len(header) < 100 or header[:16] != b'SQLite format 3\x00':
            raise ValueError('Source is not a SQLite database')
        wal_mode=header[18:20]==b'\x02\x02'
        if header[18:20] not in (b'\x01\x01',b'\x02\x02'):
            raise ValueError('Unsupported SQLite source journal mode')
        if Path(str(checked.path)+'-journal').exists():
            raise ValueError('Source rollback recovery must complete before acquisition')
        if wal_mode and sqlite3.sqlite_version_info<(3,22,0):
            raise ValueError('Read-only WAL snapshots require SQLite 3.22 or later')
        sidecars=[]
        for suffix in ('-wal','-shm'):
            sidecar=Path(str(checked.path)+suffix)
            if sidecar.exists():
                if not wal_mode:
                    raise ValueError('Unexpected WAL coordination files on DELETE source')
                opened=custody.enter_context(open_checked(sidecar,mode='rb',roots=roots))
                sidecars.append((suffix,opened,_file_sha(opened.file,deadline)))
        checked.file.seek(0)
        before = _file_sha(checked.file,deadline)
        source_path=checked.path
        source_uri=source_path.as_uri()+'?mode=ro&immutable=1'
        private_coordination=custody.enter_context(ExitStack())
        if wal_mode:
            # immutable=1 skips WAL replay. Copy the write-excluded main/WAL
            # pair (including a WAL-header database with no sidecars), then
            # let SQLite reconstruct coordination files only
            # in this private acquisition directory and apply committed WAL.
            working=destination.with_name(destination.stem+'.wal-input.db')
            streams=[(checked,working)]+[(opened,Path(str(working)+suffix))
                for suffix,opened,_ in sidecars if suffix=='-wal']
            private_identities={}
            for opened,output in streams:
                opened.file.seek(0)
                with open_checked(output,mode='xb',roots=(destination.parent,)) as copied:
                    private_identities[output]=copied.identity
                    while True:
                        if time.monotonic()>deadline:
                            raise TimeoutError('WAL copy bootstrap deadline')
                        block=opened.file.read(1024*1024)
                        if not block:
                            break
                        copied.file.write(block)
                    copied.file.flush(); os.fsync(copied.fileno())
            # Pin private coordination before replay. WAL content custody
            # excludes writers/replacement; SHM metadata custody permits the
            # read-only SQLite connection to reconstruct its private index.
            for suffix in ('-wal','-shm'):
                output=Path(str(working)+suffix)
                if output not in private_identities:
                    with open_checked(output,mode='xb',roots=(destination.parent,)) as created:
                        private_identities[output]=created.identity
            working_custody=None
            for output,identity in private_identities.items():
                owner=custody if output==working else private_coordination
                mode='sqlite_shared' if str(output).endswith('-shm') else 'rb'
                pinned=owner.enter_context(open_checked(output,mode=mode,
                    roots=(destination.parent,),expected_identity=identity))
                if output==working:
                    working_custody=pinned
            source_uri=working_custody.path.as_uri()+'?mode=ro'
        with open_checked(destination,mode='xb',roots=(destination.parent,)) as created:
            destination_identity = created.identity
        with open_checked(destination,mode='sqlite_rw',roots=(destination.parent,),expected_identity=destination_identity) as destination_custody:
            with closing(sqlite3.connect(source_uri,uri=True)) as source:
                with closing(sqlite3.connect(destination_custody.path)) as target:
                    def progress(status, remaining, total):
                        if time.monotonic() > deadline:
                            raise TimeoutError('Acquisition bootstrap deadline')
                    source.backup(target, pages=128, progress=progress)
                    target.execute('PRAGMA journal_mode=DELETE')
                    target.commit()
                # SQLite removes SHM on connection close. Verify and release
                # coordination custody after the last read, before that
                # normal private cleanup; main-file custody remains held.
                private_coordination.close()
        checked.verify()
        checked.file.seek(0)
        if _file_sha(checked.file,deadline) != before:
            raise ValueError('Source bytes changed during acquisition')
        wal_descriptor=None
        for suffix,opened,sha in sidecars:
            opened.verify(); opened.file.seek(0)
            if _file_sha(opened.file,deadline)!=sha:
                raise ValueError('Source coordination bytes changed during acquisition')
            if suffix=='-wal':
                wal_descriptor={'file':opened.path.name,'file_identity':opened.identity,
                                'sha256':sha,'byte_count':opened.path.stat().st_size}
        # Other read-only SQLite users may create an empty WAL and SHM while
        # our main-file handle excludes data writers. We never open a WAL-mode
        # original through SQLite, so these are observer coordination, not our
        # writes. A new nonempty WAL or rollback journal still fails closed.
        appeared=[suffix for suffix in ('-wal','-shm','-journal')
                  if Path(str(checked.path)+suffix).exists() and suffix not in {item[0] for item in sidecars}]
        new_wal=Path(str(checked.path)+'-wal')
        nonempty_new_wal=False
        if '-wal' in appeared:
            try:
                nonempty_new_wal=new_wal.stat().st_size>0
            except FileNotFoundError:
                pass # The observer may close and remove its empty sidecars.
        if '-journal' in appeared or nonempty_new_wal or (appeared and not wal_mode):
            raise ValueError('Source coordination changed during acquisition: '+','.join(appeared))
        stat=checked.path.stat()
        revision_files=[['',checked.identity,stat.st_size,stat.st_mtime_ns]]
        for suffix,opened,_ in sidecars:
            if suffix=='-wal' and opened.path.stat().st_size:
                stat=opened.path.stat()
                revision_files.append([suffix,opened.identity,stat.st_size,stat.st_mtime_ns])
        return checked.identity, before, {'source_revision':_sha(canonical(revision_files)),
            'source_journal_mode':'WAL' if wal_mode else 'DELETE',
            'source_wal':wal_descriptor,'source_reader_coordination_appeared':appeared,
            'snapshot_route':('NATIVE_WRITE_EXCLUSION_PRIVATE_WAL_REPLAY'
                if wal_mode else 'NATIVE_WRITE_EXCLUSION_IMMUTABLE_SQLITE_BACKUP')}


def acquire_views(config, staging_dir, *, decoder_version=DECODER_VERSION, navigation_bundle=None):
    if decoder_version not in SUPPORTED_DECODERS:
        raise ValueError('Unsupported projection decoder')
    if navigation_bundle is not None and decoder_version == 'lumen-research-1':
        raise ValueError('Legacy views cannot acquire new navigation')
    directory = Path(staging_dir)
    if not directory.absolute().is_relative_to(config.output_parent.absolute()):
        raise ValueError('Acquisition directory must be under the configured output parent')
    with hold_directory(directory.parent,roots=config.approved_roots):
        return _acquire_views_locked(config,directory,decoder_version=decoder_version,navigation_bundle=navigation_bundle)


def _acquire_views_locked(config, staging_dir, *, decoder_version=DECODER_VERSION,navigation_bundle=None):
    """Create exclusively; an interrupted acquisition is never repurposed."""
    directory = Path(staging_dir)
    parent = directory.parent
    # Check parent using the same native route boundary before creating anything.
    if parent.resolve() != parent.absolute() or not any(parent.resolve().is_relative_to(root.resolve()) for root in config.approved_roots):
        raise ValueError('Acquisition output is outside approved roots')
    directory.mkdir(exist_ok=False)
    _write_new(directory/'acquisition.json',canonical({'state':'ACQUISITION_INCOMPLETE','scope':config.scope}),directory)
    deadline = time.monotonic()+config.policy.bootstrap_seconds
    navigation = None
    if navigation_bundle is not None:
        from .navigation import capture
        navigation = capture(config,navigation_bundle,directory,deadline)
    stores = []
    inputs = [('CORE',config.core_path,config.core_domain_id,config.core_file_identity,'core.db')]
    if config.workspace_path is not None:
        inputs.append(('WORKSPACE',config.workspace_path,config.workspace_uuid,None,'workspace.db'))
    for kind, source, store_id, identity, filename in inputs:
        acquired_at = datetime.now(timezone.utc).isoformat()
        source_identity, source_sha, source_details = _backup(source,directory/filename,config.approved_roots,identity,deadline)
        with open_checked(directory/filename,mode='rb',roots=(directory,)) as frozen:
            digest = _file_sha(frozen.file,deadline)
            frozen_identity = frozen.identity
            with closing(sqlite3.connect(frozen.path.as_uri()+'?mode=ro&immutable=1',uri=True)) as db:
                db.row_factory = sqlite3.Row
                if db.execute('PRAGMA integrity_check').fetchone()[0] != 'ok':
                    raise ValueError('Acquired SQLite integrity check failed')
                if kind == 'CORE':
                    issues = check_schema(db)
                    if issues:
                        raise ValueError('Core full schema mismatch: '+','.join(issues))
                    head = db.execute('SELECT event_id,sequence_no,event_hash FROM archive_event ORDER BY sequence_no DESC LIMIT 1').fetchone()
                    registered = []
                    for row in db.execute("SELECT journal_id,payload_json FROM operational_journal WHERE record_type='LOCAL_SOURCE_REGISTERED' ORDER BY journal_id"):
                        if time.monotonic()>deadline:
                            raise TimeoutError('Acquisition bootstrap deadline')
                        payload = json.loads(row['payload_json'])
                        source_ref = payload.get('source_ref')
                        if not isinstance(source_ref,str) or not source_ref.strip() or row['journal_id']!='local:source:'+source_ref:
                            raise ValueError('Registered source identity binding mismatch')
                        raw = base64.b64decode(payload['content_b64'],validate=True)
                        registered.append({'journal_id':row['journal_id'],'source_ref':source_ref,'sha256':_sha(raw),'byte_count':len(raw),'decoder_version':'UTF8_STRICT_1'})
                    extra = {'head':dict(head) if head else None,
                             'history_record_count':db.execute('SELECT count(*) FROM archive_event').fetchone()[0],
                             'registered_sources':registered,
                             'schema_objects_sha256':_sha(canonical([[*key,value] for key,value in sorted(_schema_objects(db).items())]))}
                    schema_version = '0.2.0'
                else:
                    extra = {'revisions':_workspace_validate(db,store_id,deadline)}
                    schema_version = '1'
        view_digest = digest if decoder_version == 'lumen-research-1' else _sha(canonical([digest,decoder_version,navigation['sha256'] if navigation else None]))
        stores.append({'view_id':kind.lower()+'-'+view_digest[:24],'store_kind':kind,'store_id':store_id,
                       'schema_version':schema_version,'acquired_at':acquired_at,'file':filename,'sha256':digest,
                       'file_identity':frozen_identity,'source_identity':source_identity,'source_sha256':source_sha,**source_details,**extra})
    if time.monotonic()>deadline:
        raise TimeoutError('Acquisition bootstrap deadline')
    manifest_data = {'schema':1,'decoder_version':decoder_version,'scope':config.scope,
                          'selection':dict(config.selection),'stores':stores,'locator_copies':[],
                          'acquisition_qualification':'INDEPENDENT_STORE_SNAPSHOTS'}
    if navigation is not None:
        manifest_data['navigation'] = navigation
    manifest = canonical(manifest_data)
    vector = _sha(manifest)
    temporary = directory/'manifest.pending'
    _write_new(temporary,manifest,directory)
    temporary.replace(directory/'manifest.json')
    bindings = tuple(ViewBinding(s['view_id'],s['store_kind'],s['store_id'],s['schema_version'],s['acquired_at'],vector) for s in stores)
    views = CompletedViews(directory,vector,manifest,bindings)
    verify_views(views)
    return views


def _write_new(path,raw,root):
    with open_checked(path,mode='xb',roots=(root,)) as checked:
        checked.file.write(raw)
        checked.file.flush()
        os.fsync(checked.fileno())


def verify_views(views,deadline=None):
    if _sha(views.manifest_bytes) != views.vector_id:
        raise ValueError('View manifest digest mismatch')
    with open_checked(views.directory/'manifest.json',mode='rb',roots=(views.directory,)) as checked:
        if checked.file.read() != views.manifest_bytes:
            raise ValueError('Retained manifest digest mismatch')
    manifest = json.loads(views.manifest_bytes)
    if manifest.get('backend')=='HISTORY_NATIVE_1':
        from .history_native import verify_history_boundary
        verify_history_boundary(views,deadline)
        return
    if manifest.get('schema') != 1 or manifest.get('decoder_version') not in SUPPORTED_DECODERS:
        raise ValueError('Unsupported acquired view manifest')
    if manifest.get('navigation') is not None:
        if manifest['decoder_version'] == 'lumen-research-1':
            raise ValueError('Navigation cannot reinterpret legacy views')
        from .navigation import retained_bytes
        retained_bytes(views.directory,manifest['navigation'])
    expected = []
    for store in manifest['stores']:
        filename = {'CORE':'core.db','WORKSPACE':'workspace.db'}.get(store['store_kind'])
        if store['file'] != filename:
            raise ValueError('Manifest route invalid')
        with open_checked(views.directory/filename,mode='rb',roots=(views.directory,)) as checked:
            if checked.identity != store['file_identity'] or _file_sha(checked.file,deadline) != store['sha256']:
                raise ValueError('Frozen view identity/digest mismatch')
        expected.append(ViewBinding(store['view_id'],store['store_kind'],store['store_id'],store['schema_version'],store['acquired_at'],views.vector_id))
    if tuple(expected) != views.bindings:
        raise ValueError('View binding differs from manifest')


@contextmanager
def _frozen_connection(views,kind,deadline=None):
    """Hold verified identity/digest and native write exclusion through SQL reads."""
    verify_views(views,deadline)
    store = next(s for s in json.loads(views.manifest_bytes)['stores'] if s['store_kind']==kind)
    with open_checked(views.directory/store['file'],mode='rb',roots=(views.directory,)) as checked:
        if checked.identity!=store['file_identity'] or _file_sha(checked.file,deadline)!=store['sha256']:
            raise ValueError('Frozen view identity/digest mismatch')
        with closing(sqlite3.connect(checked.path.as_uri()+'?mode=ro&immutable=1',uri=True)) as db:
            db.row_factory = sqlite3.Row
            yield db
        checked.verify()


@lru_cache(maxsize=64)
def history_record_count(views):
    """One retained counter per view; never a head or retrieval boundary."""
    core=next(s for s in json.loads(views.manifest_bytes)['stores'] if s['store_kind']=='CORE')
    if 'history_record_count' in core:
        return core['history_record_count']
    # Older saved test views have no counter. Count once and retain the value.
    with _frozen_connection(views, 'CORE') as db:
        return db.execute('SELECT count(*) FROM archive_event').fetchone()[0]

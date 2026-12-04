"""Read explicitly configured Workspace revisions, without copying its database.

The retained catalog is metadata. Only acquired exact revisions become immutable
files in the existing run cache. Neither a source link nor a catalog row is
delivered evidence, and no note is given consequence authority.
"""
from contextlib import contextmanager
from datetime import datetime, timezone
from functools import lru_cache
import json
from pathlib import Path
import sqlite3
import time
from uuid import uuid4

from ..controller_storage import BoundDatabase
from ..workspace_store import APP_ID, REFERENCE_FIELDS, content_digest
from ..workspace_retrieval import rank_notes, _terms, _matched, _TextAnalysis
from .contracts import ArtifactRef, require_research_read_only
from .journal import digest, plain
from .paths import open_checked, hold_directory, within_roots
from .views import canonical, _write_new
from . import workspace_journal_evidence as diary

CATALOG_LIMIT = 4096
CATALOG_BYTES = 1024 * 1024
BODY_BYTES = 256 * 1024
META = ('note_id', 'revision_no', 'recorded_at', 'note_type', 'title',
        'status', 'deleted_at', 'content_sha256')


def _boundary(descriptor):
    parts=[descriptor['store_id'],descriptor['source'],descriptor['catalog']]
    if descriptor['schema_version']=='2':parts+=['2',descriptor['collections']]
    return digest(canonical(parts))


class WorkspaceSourceUnavailable(OSError):
    """Source custody was refused; no new content was acquired or trusted."""
    def __init__(self,gap):
        self.gap=gap
        super().__init__(gap)


@contextmanager
def source(config, descriptor=None, deadline=None):
    require_research_read_only(config)
    if config.workspace_path is None:
        raise ValueError('Workspace evidence is not configured')
    within_roots(config.workspace_path, config.approved_roots)
    if descriptor and (Path(descriptor['source']['path']) != config.workspace_path
            or descriptor['store_id'] != config.workspace_uuid):
        raise ValueError('Workspace source differs from approved authority')
    try:
        bound = BoundDatabase(config.workspace_path, APP_ID)
        if descriptor and bound.identity != descriptor['source']['identity']:
            raise ValueError('Workspace source identity changed')
        with bound.connection() as db:
            if db.execute("SELECT value FROM workspace_schema_meta WHERE key='store_id'").fetchone()[0] != config.workspace_uuid:
                raise ValueError('Workspace store identity changed')
            if deadline:
                db.set_progress_handler(lambda: int(time.monotonic() > deadline), 1000)
            yield db, bound.identity
    except ValueError as error:
        gaps={
            'Controller database has unverified sidecars':'WORKSPACE_SOURCE_CUSTODY_UNAVAILABLE',
            'Controller database requires DELETE journal mode':'WORKSPACE_SOURCE_CUSTODY_UNAVAILABLE',
            'Wrong controller database identity':'WORKSPACE_SOURCE_IDENTITY_CHANGED',
            'Controller database identity changed':'WORKSPACE_SOURCE_IDENTITY_CHANGED',
            'Opened file identity differs from expected identity':'WORKSPACE_SOURCE_IDENTITY_CHANGED',
            'Workspace source identity changed':'WORKSPACE_SOURCE_IDENTITY_CHANGED',
            'Workspace store identity changed':'WORKSPACE_SOURCE_IDENTITY_CHANGED'}
        if str(error) not in gaps:raise
        raise WorkspaceSourceUnavailable(gaps[str(error)]) from error


def capture_workspace(config, stamp):
    """Capture selected addresses. Hash bounded append-only entries lacking stored digests."""
    selected = config.selection['workspace_notes']
    with source(config, deadline=time.monotonic()+config.policy.bootstrap_seconds) as (db, identity):
        sql = ('SELECT '+','.join('r.'+field for field in META)+
            ",n.current_revision,r.expires_at,'NOTE' AS kind FROM workspace_note_revision r JOIN workspace_note n USING(note_id) WHERE 1=1")
        args=[]
        if selected!='*':
            sql+=' AND r.note_id IN ('+','.join('?' for _ in selected)+')'
            args.extend(selected)
        sql+=' ORDER BY r.note_id,r.revision_no LIMIT ?';args.append(CATALOG_LIMIT+1)
        catalog = [dict(row) for row in db.execute(sql,args)]
        collections=['NOTE','SCRATCHPAD']
        if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='workspace_diary_entry'").fetchone():
            collections.append('JOURNAL')
            sql='SELECT * FROM workspace_diary_entry';args=[]
            if selected!='*':
                sql+=' WHERE entry_id IN ('+','.join('?' for _ in selected)+')';args.extend(selected)
            sql+=' ORDER BY entry_id LIMIT ?';args.append(CATALOG_LIMIT+1)
            used=0
            for entry in db.execute(sql,args):
                size=len(entry['body'].encode('utf-8'));used+=size
                if size>BODY_BYTES or used>8*1024*1024:
                    raise ValueError('WORKSPACE_JOURNAL_CAPTURE_LIMIT: narrow selected entries')
                row=diary.projected(dict(entry))
                catalog.append({**{k:row[k] for k in META},'current_revision':1,'kind':'JOURNAL','expires_at':None})
    if len(catalog) > CATALOG_LIMIT or len(canonical(catalog)) > CATALOG_BYTES:
        raise ValueError('WORKSPACE_CATALOG_LIMIT: narrow the selected notes')
    origin = {'path': str(config.workspace_path), 'identity': identity}
    descriptor=dict(store_kind='WORKSPACE',store_id=config.workspace_uuid,schema_version='2',
                    source=origin,catalog=catalog,collections=collections)
    boundary = _boundary(descriptor)
    return dict(descriptor,
        view_id='workspace-'+digest(canonical([boundary,stamp]))[:24], acquired_at=stamp,
        file=None, file_identity=identity, source=origin, catalog=catalog,
        catalog_sha256=digest(canonical(catalog)), sha256=boundary,
        qualification='REVISION_METADATA_CAPTURED; BODIES_ACQUIRED_ON_DEMAND; NON_AUTHORITATIVE')


def verify_descriptor(descriptor):
    catalog = descriptor['catalog']
    if (descriptor.get('file') is not None or not isinstance(catalog, list)
            or len(catalog) > CATALOG_LIMIT or len(canonical(catalog)) > CATALOG_BYTES
            or digest(canonical(catalog)) != descriptor['catalog_sha256']
            or descriptor['schema_version'] not in ('1','2')
            or _boundary(descriptor) != descriptor['sha256']):
        raise ValueError('WORKSPACE_CATALOG: retained boundary differs')
    addresses=set()
    for row in catalog:
        address=(row['note_id'],row['revision_no'])
        if (address in addresses or type(row['revision_no']) is not int or row['revision_no'] < 1
                or (descriptor['schema_version']=='1' and (row['note_type']=='scratch' or row.get('kind','NOTE')!='NOTE'))
                or row.get('kind','NOTE') not in ('NOTE','JOURNAL')
                or (row.get('kind')=='JOURNAL' and (row['revision_no']!=1 or row['note_type']!='journal'))):
            raise ValueError('WORKSPACE_CATALOG: invalid revision address')
        addresses.add(address)


class WorkspaceNativeAdapter:
    def __init__(self, views, guard):
        self.views,self.guard = views,guard
        self.journal=guard.journal
        self.binding=next(b for b in views.bindings if b.store_kind=='WORKSPACE')
        self.descriptor=next(s for s in json.loads(views.manifest_bytes)['stores'] if s['store_kind']=='WORKSPACE')
        verify_descriptor(self.descriptor)
        from .history_native import authorized_source_config
        self.config=authorized_source_config(self.journal,views)
        require_research_read_only(self.config)
        if (self.config.workspace_path is None or self.binding.store_id!=self.config.workspace_uuid
                or Path(self.descriptor['source']['path'])!=self.config.workspace_path):
            raise ValueError('Workspace view is outside configured authority')
        self.catalog={(row['note_id'],row['revision_no']):row for row in self.descriptor['catalog']}
        self.cache=self.journal.directory/'workspace-evidence'
        self.gaps=[]

    def capabilities(self):
        domains=('NOTE','JOURNAL') if 'JOURNAL' in self.descriptor.get('collections',[]) else ('NOTE',)
        return {'store_kind':'WORKSPACE','modes':('WORKSPACE','RELATIONS','INVENTORY','INSPECT'),'domains':domains}

    def visible(self,meta):
        expiry=meta.get('expires_at')
        expired=(meta['note_type']=='scratch' and expiry is not None and
            datetime.fromisoformat(expiry.replace('Z','+00:00'))<=datetime.fromisoformat(self.descriptor['acquired_at'].replace('Z','+00:00')))
        return meta['revision_no']==meta['current_revision'] and not meta['deleted_at'] and not expired

    def _deadline(self):
        active=self.journal.active_attempt
        return active['deadline'] if active else time.monotonic()+10

    def _path(self, meta):
        name=digest(canonical([self.binding.store_id,meta['note_id'],meta['revision_no'],meta['content_sha256']]))
        return self.cache/(name+'.json')

    def _validate(self, payload, meta):
        try:
            row=payload['row'];refs=payload['references']
            if meta.get('kind')=='JOURNAL':
                entry=payload['journal_entry']
                if refs or row!=diary.projected(entry) or any(row[k]!=meta[k] for k in META) or len(row['body'].encode('utf-8'))>BODY_BYTES:
                    raise ValueError('Workspace journal digest differs')
                return payload
            if 'journal_entry' in payload:
                raise ValueError('Journal metadata is not a note revision')
            snapshot=dict(row);sha=snapshot.pop('content_sha256')
            normalized=[{key:ref[key] for key in REFERENCE_FIELDS|{'ordinal'}} for ref in refs]
            if (any(row[key]!=meta[key] for key in META) or len(row['body'].encode('utf-8'))>BODY_BYTES
                    or sha!=meta['content_sha256'] or content_digest(snapshot,normalized)!=sha):
                raise ValueError('Workspace revision digest differs')
            return payload
        except (KeyError,TypeError,ValueError) as error:
            raise ValueError('WORKSPACE_CACHE_OR_CONTENT_MISMATCH: exact revision is not valid') from error

    def _cached(self, meta):
        path=self._path(meta)
        if not path.exists():return None
        with open_checked(path,mode='rb',roots=(self.journal.directory,)) as file:
            raw=file.file.read(2*1024*1024+1)
        try:
            if len(raw)>2*1024*1024:raise ValueError('Cache bound exceeded')
            return self._validate(json.loads(raw),meta)
        except (ValueError,UnicodeError) as error:
            raise ValueError('WORKSPACE_CACHE_OR_CONTENT_MISMATCH') from error

    def _retain(self, payload, meta):
        self._validate(payload,meta)
        with self.journal.writer(),hold_directory(self.journal.directory,roots=self.config.approved_roots):
            self.cache.mkdir(exist_ok=True)
            with hold_directory(self.cache,roots=self.config.approved_roots):
                current=self._cached(meta)
                if current is not None:
                    if canonical(current['row'])!=canonical(payload['row']) or canonical(current['references'])!=canonical(payload['references']):raise ValueError('WORKSPACE_CACHE publication conflict')
                    return current
                payload=dict(payload,acquired_at=datetime.now(timezone.utc).isoformat())
                pending=self.cache/(uuid4().hex+'.pending')
                _write_new(pending,canonical(payload),self.cache)
                # Exclusive run lease and Windows no-replace rename. An interrupted
                # pending file is inert; recovery fetches the same captured version.
                pending.rename(self._path(meta))
        return payload

    def _read(self, db, meta):
        if meta.get('kind')=='JOURNAL':
            entry=db.execute('SELECT * FROM workspace_diary_entry WHERE entry_id=?',(meta['note_id'],)).fetchone()
            if entry is None:return None
            entry=dict(entry)
            return self._validate({'row':diary.projected(entry),'references':[],'journal_entry':entry},meta)
        row=db.execute('SELECT * FROM workspace_note_revision WHERE note_id=? AND revision_no=?',
                       (meta['note_id'],meta['revision_no'])).fetchone()
        if row is None:return None
        refs=[dict(r) for r in db.execute('SELECT * FROM workspace_note_reference WHERE note_id=? AND revision_no=? ORDER BY ordinal',
              (meta['note_id'],meta['revision_no']))]
        return self._validate({'row':dict(row),'references':refs},meta)

    def acquire(self, meta):
        payload=self._cached(meta)
        if payload is not None:return payload
        try:
            with source(self.config,self.descriptor,self._deadline()) as (db,_):payload=self._read(db,meta)
        except (OSError,sqlite3.DatabaseError) as error:
            self._unavailable(error);return None
        if payload is None:
            self.gaps.append('CAPTURED_WORKSPACE_REVISION_UNAVAILABLE');return None
        return self._retain(payload,meta)

    def _unavailable(self,error):
        self.gaps.append('WORKSPACE_SOURCE_UNAVAILABLE')
        if isinstance(error,WorkspaceSourceUnavailable):self.gaps.append(error.gap)

    def _ref(self, meta):
        return plain(ArtifactRef(self.binding.view_id,'WORKSPACE',self.binding.store_id,meta.get('kind','NOTE'),
            meta['note_id'],meta['revision_no'],meta['content_sha256'],None))

    def _record(self, payload):
        row=payload['row'];meta=self.catalog[(row['note_id'],row['revision_no'])]
        ref=self._ref(meta);relations=[];unresolved=0
        entry=payload.get('journal_entry') if meta.get('kind')=='JOURNAL' else None
        if entry and entry['corrects_entry_id']:
            target=self.catalog.get((entry['corrects_entry_id'],1))
            if target and target.get('kind')=='JOURNAL':
                relations.append(dict(source=ref,target=self._ref(target),label='CORRECTS',origin=ref,
                    qualification={'meaning':'AUTHOR_ASSERTED_CORRECTION; STRUCTURAL_REFERENCE_NOT_SEMANTIC_SUPPORT'}))
            else:unresolved+=1
        for link in payload['references']:
            target=None
            if link['target_kind']=='NOTE' and link['target_store_id']==self.binding.store_id:
                meta=self.catalog.get((link['target_id'],link['target_revision']))
                if meta and meta.get('kind','NOTE')=='NOTE':target=self._ref(meta)
            elif link['target_kind']=='HISTORY_EVENT' and link['target_store_id']==self.config.core_domain_id:
                from .history_native import read_history_event
                from .adapters.history_native import project_event,bind_record
                event=read_history_event(self.views,self.config,link['target_id'],deadline=self._deadline())
                if event is not None:target=bind_record(project_event(event,self.views)[0],self.views)['ref']
            if target is None:
                unresolved+=1;continue
            relations.append(dict(source=ref,target=target,label=link['role'],origin=ref,
                qualification={'meaning':'STRUCTURAL_REFERENCE_NOT_SEMANTIC_SUPPORT','original':link['qualification'],
                    'claimed_target_sha256':link['target_sha256'],
                    'digest_claim_match':None if link['target_sha256'] is None else link['target_sha256']==target['content_sha256']}))
        source_kind='WORKSPACE_JOURNAL' if entry else 'WORKSPACE_SCRATCHPAD' if row['note_type']=='scratch' else 'WORKSPACE_NOTE'
        return dict(ref=ref,text=row['body'],recorded_at=row['recorded_at'],authority='NON_AUTHORITATIVE',
            availability='CAPTURED_DELETED' if row['deleted_at'] else 'ACQUIRED_EXACT_REVISION',relations=relations,
            qualification={'source':source_kind,'title':row['title'],'note_type':row['note_type'],'status':row['status'],
                'edited_by':row['edited_by'],'edited_by_model_instance':row['edited_by_model_instance'],
                'captured_revision':row['revision_no'],'body_acquisition':'ON_DEMAND_EXACT_VERSION',
                'acquired_at':payload['acquired_at'],'unresolved_reference_count':unresolved,
                'supersedes_note_id':row['supersedes_note_id'],'supersedes_revision':row['supersedes_revision'],
                **({'author':entry['author'],'corrects_entry_id':entry['corrects_entry_id'],
                    'clock_id':entry['clock_id'],'sync_status':entry['sync_status'],
                    'principal':entry['principal'],'chat_id':entry['chat_id'],'invocation_id':entry['invocation_id']} if entry else {}),
                'expires_at':row.get('expires_at'),
                'meaning':('APPEND_ONLY_WORKING_EVIDENCE' if entry else 'TRANSIENT_SCRATCHPAD; CAPTURED_REVISION_ONLY' if row['note_type']=='scratch' else 'EDITABLE_WORKING_EVIDENCE')+'; NOT_HISTORY_ADMISSION_OR_PERMISSION'})

    def _inspect(self, ref):
        if (ref.view_id,ref.store_id)!=(self.binding.view_id,self.binding.store_id):
            raise ValueError('Workspace reference outside captured view')
        meta=self.catalog.get((ref.object_id,ref.revision))
        if meta is None or ref.kind!=meta.get('kind','NOTE') or ref.content_sha256!=meta['content_sha256']:
            raise ValueError('Workspace reference differs from captured revision')
        payload=self.acquire(meta)
        return self._record(payload) if payload else None

    def _records(self, *, deadline=None, max_bytes=None):
        records=[];used=0
        for meta in self.catalog.values():
            if not self.visible(meta):continue
            if time.monotonic()>self._deadline():raise TimeoutError('Workspace inventory deadline')
            payload=self.acquire(meta)
            if payload is None:continue
            record=self._record(payload);used+=len(canonical(record))
            if max_bytes and used>max_bytes:raise ValueError('Workspace inventory read bound')
            records.append(record)
        return records

    def search(self, query, context='', limit=3, *, paged=False):
        """Bounded query of captured current revisions in the existing source."""
        terms=_terms(query)
        analysis=_TextAnalysis()
        metas=[m for m in self.catalog.values() if self.visible(m)]
        candidates={};self.gaps=[]
        if not terms or not metas:return []
        deadline=self._deadline();used=attempted=0
        byte_limit=self.journal.policy.index_bytes if paged else min(self.journal.policy.index_bytes,8*1024*1024)
        candidate_limit=len(metas) if paged else 32
        considered=set()
        def available():
            if time.monotonic()>deadline:
                self.gaps.append('WORKSPACE_SEARCH_DEADLINE');return False
            if attempted>=candidate_limit:
                self.gaps.append('WORKSPACE_CANDIDATE_LIMIT');return False
            if used>=byte_limit:
                self.gaps.append('WORKSPACE_CANDIDATE_BYTES_LIMIT');return False
            return True
        def accept(key,payload):
            nonlocal used
            if payload is None:return True
            cost=len(canonical(payload))
            if used+cost>byte_limit:
                self.gaps.append('WORKSPACE_CANDIDATE_BYTES_LIMIT');return False
            used+=cost;candidates[key]=payload
            return True
        if not available():return []
        values=','.join('(?,?,?,?)' for _ in metas)
        args=[v for m in metas for v in (m['note_id'],m['revision_no'],m['content_sha256'],m.get('kind','NOTE'))]
        # A two-text cache avoids duplicate WHERE/ORDER tokenization without
        # retaining another document collection or building a search index.
        @lru_cache(maxsize=2)
        def hits(text):return len(analysis.matched(text or '',terms))
        search_sql=(
            'SELECT r.note_id,r.revision_no FROM captured c JOIN source_rows r '
            "ON r.note_id=c.note_id AND r.revision_no=c.revision_no AND (r.kind='JOURNAL' OR r.content_sha256=c.sha) AND r.kind=c.kind "
            'WHERE length(CAST(r.body AS BLOB))<=? AND workspace_hits(r.body)>0 '
            'ORDER BY workspace_hits(r.body) DESC,workspace_hits(r.title) DESC,length(r.body),r.note_id LIMIT ?')
        try:
            with source(self.config,self.descriptor,deadline) as (db,_):
                addresses='WITH captured(note_id,revision_no,sha,kind) AS (VALUES '+values+') '
                captured=('WITH captured(note_id,revision_no,sha,kind) AS (VALUES '+values+'), source_rows AS ('+
                          diary.source_rows('JOURNAL' in self.descriptor.get('collections',[]))+') ')
                # Availability is metadata-only (ID for journal entries, stored
                # digest for notes). Acquired content is independently checked.
                availability=('SELECT c.note_id,c.revision_no FROM captured c LEFT JOIN workspace_note_revision r '
                    "ON c.kind='NOTE' AND r.note_id=c.note_id AND r.revision_no=c.revision_no AND r.content_sha256=c.sha ")
                if 'JOURNAL' in self.descriptor.get('collections',[]):
                    availability+=("LEFT JOIN workspace_diary_entry j ON c.kind='JOURNAL' AND j.entry_id=c.note_id "
                                   "WHERE (c.kind='NOTE' AND r.note_id IS NULL) OR (c.kind='JOURNAL' AND j.entry_id IS NULL) LIMIT 1")
                else:availability+='WHERE r.note_id IS NULL LIMIT 1'
                absent=db.execute(addresses+availability,args).fetchone()
                if absent:self.gaps.append('CAPTURED_WORKSPACE_REVISION_UNAVAILABLE')
                db.create_function('workspace_hits',1,hits,deterministic=True)
                rows=db.execute(captured+search_sql,(*args,BODY_BYTES,candidate_limit+1)).fetchall()
                if len(rows)>candidate_limit:self.gaps.append('WORKSPACE_CANDIDATE_LIMIT')
                for row in rows[:candidate_limit]:
                    if not available():break
                    key=(row[0],row[1]);considered.add(key);attempted+=1
                    meta=self.catalog[key]
                    payload=self._cached(meta) or self._read(db,meta)
                    if payload is None:self.gaps.append('CAPTURED_WORKSPACE_REVISION_UNAVAILABLE')
                    if not accept(key,payload):break
        except (OSError,sqlite3.DatabaseError) as error:
            if time.monotonic()>deadline:self.gaps.append('WORKSPACE_SEARCH_DEADLINE')
            else:self._unavailable(error)
        # Already acquired evidence remains searchable if the live source loses
        # a version. The same count/byte/deadline budget applies to cached bodies.
        # Only addresses are scanned to find cached files; body reads remain capped.
        cached=sorted((m for m in metas if self._path(m).exists()),
            key=lambda m:(-hits(m.get('title')),m['note_id'],m['revision_no']))
        for meta in cached:
            key=(meta['note_id'],meta['revision_no'])
            if key in considered:continue
            if not available():break
            considered.add(key);attempted+=1
            if not accept(key,self._cached(meta)):break
        maximum=max(1,min(2048,self.journal.policy.content_bytes//8))
        if time.monotonic()>deadline:
            self.gaps.append('WORKSPACE_SEARCH_DEADLINE');return []
        ranked=rank_notes([p['row'] for p in candidates.values()],query,context=context,limit=limit,max_bytes=maximum,_analysis=analysis)
        records=[]
        for note in ranked:
            if time.monotonic()>deadline:
                self.gaps.append('WORKSPACE_SEARCH_DEADLINE');break
            meta=self.catalog[(note['note_id'],note['revision_no'])]
            payload=self._retain(candidates[(note['note_id'],note['revision_no'])],meta)
            records.append(dict(self._record(payload),selected_passages=note['selected_passages']))
        return records

    def snapshot_data(self, query, context=''):
        """Retain ranked addresses/passages once; later pages read exact cached bodies.

        This is a query result in the existing run cache, not a Workspace index.
        Captured source revisions and the query bind its identity. Budget/source
        gaps remain attached to every page and cannot imply exhaustive absence.
        """
        key={'query':query,'context':context,'view':self.binding.view_id,'version':1}
        path=self.cache/('search-'+digest(canonical(key))+'.json')
        if path.exists():
            with open_checked(path,mode='rb',roots=(self.journal.directory,)) as file:
                raw=file.file.read(self.journal.policy.index_bytes+1)
            envelope=json.loads(raw);data=envelope['data']
            if len(raw)>self.journal.policy.index_bytes or data['key']!=key or digest(canonical(data))!=envelope['sha256']:
                raise ValueError('WORKSPACE_SEARCH_SNAPSHOT_MISMATCH')
            self.gaps=list(data['gaps'])
            return data
        records=self.search(query,context,limit=max(1,len(self.catalog)),paged=True)
        data={'key':key,'gaps':list(self.gaps),'members':[
            {'note_id':r['ref']['object_id'],'revision_no':r['ref']['revision'],'passages':r['selected_passages']} for r in records]}
        # A new read may retry a failed initial acquisition against the same
        # captured revisions. Do not pin an empty, incomplete result forever.
        if not records and self.gaps:return data
        raw=canonical({'data':data,'sha256':digest(canonical(data))})
        if len(raw)>self.journal.policy.index_bytes:
            raise ValueError('WORKSPACE_SEARCH_SNAPSHOT_BYTES_LIMIT')
        with self.journal.writer(),hold_directory(self.journal.directory,roots=self.config.approved_roots):
            self.cache.mkdir(exist_ok=True)
            with hold_directory(self.cache,roots=self.config.approved_roots):
                if not path.exists():
                    pending=self.cache/(uuid4().hex+'.pending')
                    _write_new(pending,raw,self.cache)
                    pending.rename(path)
        return data

    def snapshot_record(self, member):
        meta=self.catalog.get((member['note_id'],member['revision_no']))
        if meta is None:raise ValueError('WORKSPACE_SEARCH_SNAPSHOT_MISMATCH')
        payload=self._cached(meta)
        if payload is None:raise ValueError('WORKSPACE_SEARCH_SNAPSHOT_BODY_UNAVAILABLE')
        return dict(self._record(payload),selected_passages=member['passages'])

    def search_snapshot(self, query, context=''):
        data=self.snapshot_data(query,context)
        return [self.snapshot_record(m) for m in data['members']]

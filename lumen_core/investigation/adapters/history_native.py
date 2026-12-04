"""Original event reads and compact, source-body-free HISTORY presentation."""
import base64,hashlib,json,time,re
from dataclasses import asdict
from ..contracts import ArtifactRef,CompletedViews,ViewBinding
from ..history_native import read_history_event,is_history_native,authorized_source_config
from ..views import canonical
from ..journal import plain
from .presentation import history_text,history_body
from .sources import _source_roles
from .core import CoreAdapter


class SourceRouteUnavailable(ValueError):
    """A valid declared source address has no approved registered bytes."""
    def __init__(self,ref,source):
        self.ref=ref
        self.source={key:source[key] for key in ('status','source_ref','qualification') if key in source}
        super().__init__('SOURCE_ROUTE_UNRESOLVED')


def project_event(raw,views):
    binding=views.bindings[0]
    data={k:({'bytes_b64':base64.b64encode(v).decode(),'sha256':hashlib.sha256(v).hexdigest()} if isinstance(v,bytes) else v) for k,v in raw.items()}
    sha=hashlib.sha256(canonical(data)).hexdigest()
    ref=asdict(ArtifactRef('history-content','CORE',binding.store_id,'archive_event',raw['event_id'],None,sha,None))
    payload=json.loads(raw['payload_json']);body=history_body(payload);history=body.get('history_record',{})
    fields=history.get('fields',{}) if isinstance(history,dict) else {}
    from ..salience import entry_identity,metadata
    aliases=[raw['event_id'],'H'+str(raw['sequence_no']),body.get('candidate_id'),entry_identity(history)[1]]
    record={'ref':ref,'text':history_text(data,payload),'authority':'CORE_RECORD','decoder_version':'lumen-research-4',
            'identity_aliases':sorted({v for v in aliases if isinstance(v,str) and v}),
            **{k:raw[k] for k in ('recorded_at','occurred_at','sequence_no','source_ref')},'relations':[]}
    record['salience']=metadata(history,raw.get('occurred_at'),typed_anchor=True)
    record['source_refs']=_source_roles(dict(record,payload=payload),typed=True)
    record['sources']=[dict(role,status='NOT_RETRIEVED',source_ref=role['target'],qualification='DECLARED_BINDING; ORIGINAL_SOURCE_NOT_FETCHED') for role in record['source_refs']]
    for role in record['source_refs']:
        expected=role.get('binding',{}).get('source_hash')
        if isinstance(expected,str) and re.fullmatch('sha256:[0-9a-f]{64}',expected):
            source=dict(ref,kind='operational_journal',object_id='local:source:'+role['target'],content_sha256=expected[7:])
            record['relations'].append({'source':ref,'target':source,'label':role['role'],'origin':ref,
                'qualification':{'basis':'DECLARED_EVIDENCE_BINDING_NOT_INDEPENDENT_VERIFICATION','binding':role['binding'],'resolution_status':'NOT_RETRIEVED'}})
    if raw.get('parent_event_id'):
        parent=dict(ref,object_id=raw['parent_event_id'],content_sha256=None)
        record['relations'].append({'source':ref,'target':parent,'label':'PREDECESSOR_ORDER','qualification':'ORDER_ONLY_NOT_CAUSATION','origin':ref})
    return record,{'candidate_id':body.get('candidate_id'),'history_record':history}


def bind_record(record,views):
    view=views.bindings[0].view_id
    def bind(value):
        if isinstance(value,dict):
            result={k:bind(v) for k,v in value.items()}
            if result.get('view_id')=='history-content':result['view_id']=view
            return result
        if isinstance(value,list):return [bind(v) for v in value]
        return value
    return bind(record)


class HistoryNativeAdapter(CoreAdapter):
    def _offer_source_navigation(self,record,metadata,deadline):
        from ..source_navigation import Capture,locators,provenance_text
        fields=metadata.get('history_record',{}).get('fields',{})
        provenance=provenance_text(fields)
        if not locators(provenance):
            record['source_navigation']={'status':'EXACT_LOCATOR_UNAVAILABLE'}
            return record
        targets=[edge['target'] for edge in record.get('relations',[])
                 if edge.get('label')=='PRIMARY_SEMANTIC_SUPPORT' and edge.get('target',{}).get('kind')=='operational_journal']
        targets={json.dumps(target,sort_keys=True):target for target in targets}
        if len(targets)!=1:
            record['source_navigation']={'status':'EXACT_SOURCE_BINDING_UNAVAILABLE'}
            return record
        target=next(iter(targets.values()))
        try:
            self.guard._selected(target['store_kind'],target['kind'],target['object_id'])
            source=self._inspect(ArtifactRef(**target))
            if source is None:raise ValueError('SOURCE_ROUTE_UNRESOLVED')
            raw=source.get('text','').encode('utf-8')
            if hashlib.sha256(raw).hexdigest()==target['content_sha256']:
                for descriptor in record.get('sources',[]):
                    if (descriptor.get('role')=='PRIMARY_SEMANTIC_SUPPORT'
                            and 'local:source:'+descriptor.get('source_ref','')==target['object_id']):
                        descriptor.update(status='HASH_VERIFIED_FOR_NAVIGATION',
                            qualification='REGISTERED_BYTES_HASH_VERIFIED; SOURCE_CONTENT_NOT_DELIVERED')
                for edge in record.get('relations',[]):
                    if edge.get('label')=='PRIMARY_SEMANTIC_SUPPORT' and edge.get('target')==target:
                        edge['qualification']=dict(edge.get('qualification',{}),resolution_status='HASH_VERIFIED_FOR_NAVIGATION',
                            content_exposure='SOURCE_CONTENT_NOT_DELIVERED')
            window=max(4,min(16384,self.guard.journal.policy.content_bytes//2))
            navigation=Capture(raw,target['content_sha256'],deadline=deadline).resolve(provenance,window)
        except SourceRouteUnavailable:
            navigation={'status':'SOURCE_ROUTE_UNRESOLVED'}
        except ValueError as exc:
            # Optional navigation must not turn an inspectable History record
            # into an unavailable source. Ordinary declared routes remain intact.
            navigation={'status':str(exc)}
        spans=navigation.pop('spans',[])
        offered=spans[:8]
        navigation.update(offered_span_count=len(offered),remaining_span_count=len(spans)-len(offered),
                          qualification='EXACT_SOURCE_NAVIGATION_ONLY; ORIGINAL_CONTENT_REQUIRES_INSPECT')
        if len(spans)>len(offered):
            navigation['status']='PARTIAL'
            navigation['gaps']=sorted(set(navigation.get('gaps',[])+['SOURCE_NAVIGATION_FRONTIER_PARTIAL']))
        record['source_navigation']=navigation
        record['offered_refs']=[dict(target,span_id=span['span_id']) for span in offered]
        return record

    def _rebind_frozen(self,value,old_view):
        def reb(v):
            if isinstance(v,dict):return {k:(self.binding.view_id if k=='view_id' and x==old_view else reb(x)) for k,x in v.items()}
            if isinstance(v,list):return [reb(x) for x in v]
            return v
        origin=plain(value['ref'])
        value=reb(value);value['current_metadata_qualification']='MUTABLE_CORE_FROM_RETAINED_FROZEN_ACQUISITION'
        value['frozen_origin_ref']=origin
        value['frozen_acquisition']=json.loads(self.views.manifest_bytes)['frozen_core']
        return value

    def frozen_records(self,domain,deadline):
        frozen=self._frozen()
        return [self._rebind_frozen(r,frozen.binding.view_id) for r in frozen._records(deadline=deadline,projected=True) if r['ref']['kind']==domain]

    def _revision(self,db):
        row=db.execute("SELECT payload FROM journal_entry WHERE kind IN ('INDEX_PUBLISHED','LIBRARY_BOUND') AND json_extract(payload,'$.vector')=? ORDER BY sequence DESC LIMIT 1",(self.views.vector_id,)).fetchone()
        if row is None:raise ValueError('Native History publication missing')
        return json.loads(row[0])['projection_revision']

    def _frozen(self):
        descriptor=json.loads(self.views.manifest_bytes).get('frozen_core')
        if descriptor is None:raise ValueError('FROZEN_CORE_ACQUISITION_REQUIRED')
        from pathlib import Path
        from ..paths import open_checked
        directory=Path(descriptor['directory'])
        with open_checked(directory/'manifest.json',mode='rb',roots=self.guard.config.approved_roots) as file:raw=file.file.read()
        if hashlib.sha256(raw).hexdigest()!=descriptor['vector_id']:raise ValueError('Frozen Core manifest mismatch')
        views=CompletedViews(directory,descriptor['vector_id'],raw,tuple(ViewBinding(**b) for b in descriptor['bindings']))
        return CoreAdapter(views,None)

    def _inspect(self,ref):
        deadline=self.guard.journal.active_attempt['deadline'] if self.guard.journal.active_attempt else time.monotonic()+10
        if ref.kind=='archive_event':
            raw=read_history_event(self.views,authorized_source_config(self.guard.journal,self.views),ref.object_id,deadline=deadline)
            if raw is None:return None
            record,metadata=project_event(raw,self.views)
            if ref.content_sha256 is not None and record['ref']['content_sha256']!=ref.content_sha256:raise ValueError('Exact History content digest mismatch')
            # Fetch only this compact projection; no original-record enumeration.
            from ..history_library import connection
            with connection(self.guard.journal,self.views,deadline) as (query,_):
                db=query.db
                head=json.loads(self.views.manifest_bytes)['stores'][0]['head']
                row=db.execute('SELECT record FROM history_version WHERE event_id=? AND head<=? AND revision<=? ORDER BY revision DESC,id DESC LIMIT 1',(ref.object_id,head['sequence_no'],self._revision(db))).fetchone()
            if row:
                cached=json.loads(row[0])
                if cached['ref']['content_sha256']!=record['ref']['content_sha256']:raise ValueError('INDEX_CORRUPT: History content mismatch')
                record=cached
            return self._offer_source_navigation(bind_record(record,self.views),metadata,deadline)
        frozen_descriptor=json.loads(self.views.manifest_bytes).get('frozen_core')
        frozen_source=None
        if ref.kind=='operational_journal' and ref.object_id.startswith('local:source:') and frozen_descriptor:
            frozen=self._frozen();old=dict(asdict(ref),view_id=frozen.binding.view_id,span_id=None,content_sha256=None)
            frozen_source=frozen._inspect(ArtifactRef(**old))
            if frozen_source and frozen_source['ref']['content_sha256']==ref.content_sha256:
                return self._rebind_frozen(frozen_source,frozen.binding.view_id)
        if ref.kind=='operational_journal' and ref.object_id.startswith('local:source:') and ref.content_sha256:
            from ..history_native import history_connection
            from .sources import _resolve_source_from_db
            with history_connection(self.views,authorized_source_config(self.guard.journal,self.views),deadline) as db:
                source=_resolve_source_from_db(ref.object_id,db)
            if source.get('status')=='SOURCE_ROUTE_UNRESOLVED':
                raise SourceRouteUnavailable(ref,source)
            if source.get('sha256')!=ref.content_sha256:raise ValueError('SOURCE_HASH_MISMATCH')
            return {'ref':asdict(ref),'text':source.get('text') or '', 'source':source,'decoder_version':self.decoder,
                    'authority':'DECLARED_HASH_BOUND_REGISTERED_SOURCE','relations':[]}
        frozen=self._frozen();old=asdict(ref);old['view_id']=frozen.binding.view_id
        value=frozen._inspect(ArtifactRef(**old))
        if value:
            value=self._rebind_frozen(value,frozen.binding.view_id)
        return value

    def _records(self,*,deadline=None,max_bytes=None,projected=False):
        from ..history_library import connection
        with connection(self.guard.journal,self.views,deadline or time.monotonic()+10) as (query,_):
            db=query.db
            head=json.loads(self.views.manifest_bytes)['stores'][0]['head']
            cut=head['sequence_no'] if head else 0
            revision=self._revision(db)
            rows=db.execute('SELECT record FROM history_version v WHERE head<=? AND revision<=? AND id=(SELECT id FROM history_version w WHERE w.event_id=v.event_id AND w.head<=? AND w.revision<=? ORDER BY revision DESC,id DESC LIMIT 1) ORDER BY event_id',(cut,revision,cut,revision))
            return [bind_record(json.loads(r[0]),self.views) for r in rows]

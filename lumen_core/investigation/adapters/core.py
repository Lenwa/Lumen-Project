from contextlib import closing
from dataclasses import asdict, replace
import base64
import hashlib
import json
import sqlite3

from ...database import CORE_TABLES
from ..contracts import ArtifactRef
from ..views import canonical, verify_views, _frozen_connection
from . import result, bounded_result, check_deadline
from .sources import _resolve_source, _source_roles, _resolve_source_from_db, resolve_binding
from .presentation import history_text, history_body, LEGACY_VERSION


class CoreAdapter:
    def __init__(self,views,guard):
        self.views,self.guard = views,guard
        self.binding = next(b for b in views.bindings if b.store_kind=='CORE')
        self.decoder = json.loads(views.manifest_bytes)['decoder_version']

    def capabilities(self):
        return {'store_kind':'CORE','modes':('TEXT','RELATIONS','INVENTORY','INSPECT'),'domains':CORE_TABLES}

    def _records(self,*,deadline=None,max_bytes=None,projected=False):
        import time
        active = self.guard.journal.active_attempt if self.guard else None
        deadline = deadline if deadline is not None else (active['deadline'] if active else None)
        selection = json.loads(self.views.manifest_bytes)['selection']['core_tables']
        records = []
        source_cache = {}
        history_bodies = {}
        size = 0
        with _frozen_connection(self.views,'CORE',deadline) as db:
            db.row_factory = sqlite3.Row
            for table in CORE_TABLES:
                if table not in selection:
                    continue
                columns = db.execute('PRAGMA table_info('+table+')').fetchall()
                keys = [row['name'] for row in sorted(columns,key=lambda r:r['pk']) if row['pk']]
                order = ','.join(keys)
                for row in db.execute('SELECT * FROM '+table+' ORDER BY '+order):
                    check_deadline(self.guard)
                    if deadline is not None and time.monotonic()>deadline:
                        raise TimeoutError('Core enumeration deadline')
                    raw = dict(row)
                    object_id = str(raw[keys[0]]) if len(keys)==1 else canonical([raw[key] for key in keys]).decode()
                    data = {key:({'bytes_b64':base64.b64encode(value).decode(),'sha256':hashlib.sha256(value).hexdigest()} if isinstance(value,bytes) else value) for key,value in raw.items()}
                    digest = hashlib.sha256(canonical(data)).hexdigest()
                    ref = ArtifactRef(self.binding.view_id,'CORE',self.binding.store_id,table,object_id,None,digest,None)
                    record = {'ref':asdict(ref),'record':data,'authority':'CORE_RECORD','decoder_version':self.decoder}
                    if 'payload_json' in raw:
                        record['payload'] = json.loads(raw['payload_json'])
                    record['text'] = canonical(data).decode('utf-8')
                    if self.decoder != LEGACY_VERSION and table == 'archive_event':
                        record['text'] = history_text(data, record.get('payload'))
                        history_bodies[object_id] = history_body(record.get('payload'))
                        body=history_bodies[object_id]
                        history=body.get('history_record',{})
                        fields=history.get('fields',{}) if isinstance(history,dict) else {}
                        aliases=[object_id,body.get('candidate_id')]
                        if isinstance(raw.get('sequence_no'),int):
                            aliases.append('H'+str(raw['sequence_no']))
                        if isinstance(fields,dict):
                            from ..salience import TEMPORAL_FIELDS,entry_identity
                            if self.decoder=='lumen-research-4':
                                aliases.append(entry_identity(history)[1])
                            else:
                                aliases.extend(v for k,v in fields.items() if k.endswith('_ID') and k!='Source_ID'
                                    and (self.decoder!='lumen-research-3' or k not in TEMPORAL_FIELDS))
                        record['identity_aliases']=sorted({a for a in aliases if isinstance(a,str) and a})
                        if self.decoder in ('lumen-research-3','lumen-research-4') and isinstance(history,dict) and history.get('record_type') in ('OBSERVATION','DECISION_REVISION','GOAL_INTEREST','PROJECT_CHANGE','PROVENANCE','SOURCE'):
                            from ..salience import metadata
                            record['salience']=metadata(history,raw.get('occurred_at'),typed_anchor=self.decoder=='lumen-research-4')
                    record.update({key:raw[key] for key in ('recorded_at','occurred_at','sequence_no','source_ref') if key in raw})
                    record['source_refs'] = _source_roles(record, typed=self.decoder != LEGACY_VERSION)
                    record['sources'] = []
                    for role in record['source_refs']:
                        source = ((resolve_binding(role,db,source_cache) if self.decoder != LEGACY_VERSION else _resolve_source_from_db(role['target'],db)) if 'operational_journal' in selection else
                                  {'status':'SOURCE_ROUTE_UNRESOLVED','source_ref':role['target'],'qualification':'OUTSIDE_SELECTED_DOMAIN'})
                        source.update(role=role['role'])
                        if self.decoder != LEGACY_VERSION:
                            source.update({k:role[k] for k in ('source_id','binding') if k in role})
                            if source['status'] != 'OK':
                                record.setdefault('relation_gaps', []).append({'reason':source['status'], 'source_ref':role['target'],
                                    'qualification':source.get('qualification')})
                        record['sources'].append(source)
                    if table=='operational_journal' and raw.get('record_type')=='LOCAL_SOURCE_REGISTERED':
                        record['source'] = _resolve_source_from_db(ref.object_id,db)
                        if record['source']['text'] is not None:
                            record['text'] = record['source']['text']
                    if table=='operational_journal' and raw.get('record_type')!='LOCAL_SOURCE_REGISTERED':
                        record['qualification'] = 'OPERATIONAL_AUDIT_NOT_PRIMARY_SOURCE'
                    if projected:
                        # Retrieval delivers text and source descriptors, not
                        # raw envelopes or duplicate resolved source bodies.
                        # Keep relation fields until projection is complete.
                        record.pop('payload',None)
                        record['record'] = {key:value for key,value in data.items()
                                            if key not in ('payload_json','exact_bytes')}
                        for source in record['sources'] + ([record['source']] if 'source' in record else []):
                            source.pop('bytes_b64',None)
                            source.pop('text',None)
                    size += len(canonical(record))
                    if max_bytes is not None and size>max_bytes:
                        raise ValueError('INDEX_LIMIT')
                    records.append(record)
        addresses = {(r['ref']['kind'],r['ref']['object_id']):r['ref'] for r in records}
        projection_size=0
        for record in records:
            check_deadline(self.guard)
            if deadline is not None and time.monotonic()>deadline:
                raise TimeoutError('Core relation projection deadline')
            table,data = record['ref']['kind'],record['record']
            relations = []
            def relation(kind,object_id,label,qualification=None,source=None):
                if object_id is None:
                    return
                target = addresses.get((kind,object_id))
                if target is None:
                    target = asdict(ArtifactRef(self.binding.view_id,'CORE',self.binding.store_id,kind,object_id,None,None,None))
                    qualification = {'availability':'UNAVAILABLE_OR_OUTSIDE_SELECTION','original':qualification}
                relations.append({'source':source or record['ref'],'target':target,'label':label,'qualification':qualification,'origin':record['ref']})
            if table=='archive_event':
                relation('archive_event',data.get('parent_event_id'),'PREDECESSOR_ORDER','ORDER_ONLY_NOT_CAUSATION')
            pairs = {'interpretation_evidence':('interpretation','interpretation_id','evidence','evidence_id'),
                     'candidate_evidence':('candidate','candidate_id','evidence','evidence_id'),
                     'candidate_interpretation':('candidate','candidate_id','interpretation','interpretation_id')}
            if table in pairs:
                source_kind,source_key,kind,key = pairs[table]
                source = addresses.get((source_kind,data[source_key]))
                if source is None:
                    source = asdict(ArtifactRef(self.binding.view_id,'CORE',self.binding.store_id,source_kind,data[source_key],None,None,None))
                relation(kind,data[key],data['relation_type'],data.get('qualifications_json'),source)
            if table=='lineage' and data['parent_type'] in CORE_TABLES:
                source = addresses.get((data['child_type'],data['child_id']))
                relation(data['parent_type'],data['parent_id'],data['relation_type'],data.get('qualifications_json'),source)
            elif table=='lineage':
                record['relation_gaps'] = [{'reason':'UNSUPPORTED_ENDPOINT_TYPE','child_type':data['child_type'],'parent_type':data['parent_type'],
                                           'label':data['relation_type'],'qualification':data.get('qualifications_json')}]
            for role in record['source_refs']:
                qualification = 'STRUCTURAL_SOURCE_ASSOCIATION_NOT_SEMANTIC_SUPPORT'
                if self.decoder != LEGACY_VERSION and 'binding' in role:
                    resolved = next(s for s in record['sources'] if s.get('binding') == role['binding'])
                    qualification = {'basis':'DECLARED_EVIDENCE_BINDING_NOT_INDEPENDENT_VERIFICATION',
                                     'binding':role['binding'], 'resolution_status':resolved['status']}
                relation('operational_journal','local:source:'+role['target'],role['role'],qualification)
            record['relations'] = relations
            if projected:
                record.pop('record')
            projection_size+=len(canonical(record))
            if max_bytes is not None and projection_size>max_bytes:
                raise ValueError('INDEX_LIMIT')
        if self.decoder != LEGACY_VERSION:
            from ..navigation import project
            project(records,history_bodies,self.views,deadline)
            if self.decoder in ('lumen-research-3','lumen-research-4'):
                from ..salience import project_temporal_links
                project_temporal_links(records,history_bodies)
            if max_bytes is not None and sum(len(canonical(r)) for r in records)>max_bytes:
                raise ValueError('INDEX_LIMIT')
        return records

    def _inspect(self,ref):
        for record in self._records(projected=True):
            current = ArtifactRef(**record['ref'])
            if (current.view_id,current.store_id,current.kind,current.object_id)==(ref.view_id,ref.store_id,ref.kind,ref.object_id):
                if ref.content_sha256 is not None and ref.content_sha256 != current.content_sha256:
                    raise ValueError('Exact Core content digest mismatch')
                return record
        return None

    def verify_evidence(self,record,deadline):
        """Check one returned legacy body against its sealed original row."""
        from ..paths import open_checked
        import time
        ref=ArtifactRef(**record['ref'])
        manifest=json.loads(self.views.manifest_bytes)
        selected=manifest['selection']['core_tables']
        if (ref.view_id,ref.store_kind,ref.store_id)!=(self.binding.view_id,'CORE',self.binding.store_id) or ref.kind not in selected or ref.kind not in CORE_TABLES:
            raise ValueError('LIBRARY_CONTENT_MISMATCH: evidence outside sealed source')
        if ref.revision is not None or record.get('authority')!='CORE_RECORD' or record.get('decoder_version')!=self.decoder:
            raise ValueError('LIBRARY_CONTENT_MISMATCH: evidence source qualifiers differ')
        store=next(s for s in manifest['stores'] if s['store_kind']=='CORE')
        if store['file']!='core.db':
            raise ValueError('LIBRARY_CONTENT_MISMATCH: sealed source route differs')
        if time.monotonic()>deadline:raise TimeoutError('Selected evidence deadline')
        # RouteGuard has verified this frozen acquisition. Hold the exact file
        # identity and native write exclusion for the point read; do not hash
        # or enumerate the database again here.
        with open_checked(self.views.directory/'core.db',mode='rb',roots=(self.views.directory,),expected_identity=store['file_identity']) as file:
            with closing(sqlite3.connect(file.path.as_uri()+'?mode=ro&immutable=1',uri=True)) as db:
                db.row_factory=sqlite3.Row;db.execute('PRAGMA query_only=ON')
                db.set_progress_handler(lambda:int(time.monotonic()>deadline),1000)
                columns=db.execute('PRAGMA table_info('+ref.kind+')').fetchall()
                keys=[row['name'] for row in sorted(columns,key=lambda r:r['pk']) if row['pk']]
                values=[ref.object_id] if len(keys)==1 else json.loads(ref.object_id)
                if not keys or not isinstance(values,list) or len(keys)!=len(values):
                    raise ValueError('LIBRARY_CONTENT_MISMATCH: evidence row identity differs')
                predicate=' AND '.join('"'+key.replace('"','""')+'"=?' for key in keys)
                raw=db.execute('SELECT * FROM '+ref.kind+' WHERE '+predicate,values).fetchone()
                if raw is None:raise ValueError('LIBRARY_CONTENT_MISMATCH: evidence original unavailable')
                identity=str(raw[keys[0]]) if len(keys)==1 else canonical([raw[key] for key in keys]).decode()
                if identity!=ref.object_id:
                    raise ValueError('LIBRARY_CONTENT_MISMATCH: evidence row identity is not canonical')
                data={key:({'bytes_b64':base64.b64encode(value).decode(),'sha256':hashlib.sha256(value).hexdigest()} if isinstance(value,bytes) else value) for key,value in dict(raw).items()}
                if hashlib.sha256(canonical(data)).hexdigest()!=ref.content_sha256:
                    raise ValueError('LIBRARY_CONTENT_MISMATCH: evidence original digest differs')
                for key in ('recorded_at','occurred_at','sequence_no','source_ref'):
                    if key in data and record.get(key)!=data[key]:
                        raise ValueError('LIBRARY_CONTENT_MISMATCH: evidence temporal/source metadata differs')
                expected=canonical(data).decode('utf-8')
                history=self.decoder!=LEGACY_VERSION and ref.kind=='archive_event'
                if history:
                    expected=history_text(data,json.loads(data['payload_json']))
                elif ref.kind=='operational_journal' and data.get('record_type')=='LOCAL_SOURCE_REGISTERED':
                    source=_resolve_source_from_db(ref.object_id,db)
                    if source['text'] is not None:expected=source['text']
                    descriptor={key:value for key,value in source.items() if key not in ('text','bytes_b64')}
                    if record.get('source')!=descriptor:
                        raise ValueError('LIBRARY_CONTENT_MISMATCH: registered source descriptor differs')
                text=record.get('text','')
                permitted_navigation=history and manifest.get('navigation') is not None
                if permitted_navigation:
                    from ..legacy_navigation import verify_navigation
                    if verify_navigation(text,expected,data,self.views,db,deadline):
                        record['navigation_validation']='NAVIGATION_TARGET_COMPLETENESS_NOT_REVERIFIED'
                elif not isinstance(text,str) or text!=expected:
                    raise ValueError('LIBRARY_CONTENT_MISMATCH: evidence text differs from sealed original')
            file.verify()
        if time.monotonic()>deadline:raise TimeoutError('Selected evidence deadline')

    def read(self,request):
        if self.guard is None:
            raise ValueError('Adapter requires journal-owned route guard')
        self.guard.authorize(request)
        action = request.action
        if isinstance(action.target,ArtifactRef) and action.target.store_kind!='CORE':
            raise ValueError('Core adapter target kind mismatch')
        if action.mode=='INVENTORY' and action.target.store_kind!='CORE':
            raise ValueError('Core adapter inventory kind mismatch')
        if action.kind=='INSPECT':
            record = self._inspect(action.target)
            return bounded_result(request,self.views,[record] if record else [],self.guard,status='OK' if record else 'UNAVAILABLE')
        if action.mode=='INVENTORY':
            records = [r for r in self._records() if r['ref']['kind']==action.target.domain]
            return bounded_result(request,self.views,records,self.guard)
        return result(request,self.views,[],status='INDEX_REQUIRED')

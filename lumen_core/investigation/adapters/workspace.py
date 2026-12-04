from contextlib import closing
from dataclasses import asdict
import json
import sqlite3

from ..contracts import ArtifactRef
from ..views import verify_views, _workspace_validate, _frozen_connection
from . import result, bounded_result, check_deadline


class WorkspaceAdapter:
    def __init__(self,views,guard):
        self.views,self.guard = views,guard
        self.binding = next(b for b in views.bindings if b.store_kind=='WORKSPACE')

    def capabilities(self):
        return {'store_kind':'WORKSPACE','modes':('TEXT','RELATIONS','INVENTORY','INSPECT'),'domains':('NOTE',)}

    def _records(self,*,deadline=None,max_bytes=None):
        import time
        from ..views import canonical
        active = self.guard.journal.active_attempt if self.guard else None
        deadline = deadline if deadline is not None else (active['deadline'] if active else None)
        selection = json.loads(self.views.manifest_bytes)['selection']['workspace_notes']
        records = []
        size = 0
        with _frozen_connection(self.views,'WORKSPACE',deadline) as db:
            db.row_factory = sqlite3.Row
            _workspace_validate(db,self.binding.store_id,deadline)
            for row in db.execute('SELECT * FROM workspace_note_revision ORDER BY note_id,revision_no'):
                check_deadline(self.guard)
                if deadline is not None and time.monotonic()>deadline:
                    raise TimeoutError('Workspace enumeration deadline')
                data = dict(row)
                if selection!='*' and data['note_id'] not in selection:
                    continue
                ref = ArtifactRef(self.binding.view_id,'WORKSPACE',self.binding.store_id,'NOTE',row['note_id'],row['revision_no'],row['content_sha256'],None)
                refs = [dict(r) for r in db.execute('SELECT * FROM workspace_note_reference WHERE note_id=? AND revision_no=? ORDER BY ordinal',(row['note_id'],row['revision_no']))]
                records.append({'ref':asdict(ref),**data,'text':row['body'],'references':refs,'relations':[], 'authority':'NON_AUTHORITATIVE',
                                'availability':'DELETED' if row['deleted_at'] else 'AVAILABLE','current_metadata_qualification':'FROZEN_ACQUISITION_ONLY'})
                size += len(canonical(records[-1]))
                if max_bytes is not None and size>max_bytes:
                    raise ValueError('INDEX_LIMIT')
        addresses = {(r['note_id'],r['revision_no']):r['ref'] for r in records}
        core_binding = next((b for b in self.views.bindings if b.store_kind=='CORE'),None)
        core_addresses = {}
        if core_binding and any(reference['target_kind']=='HISTORY_EVENT' and reference['target_store_id']==core_binding.store_id for r in records for reference in r['references']):
            from .core import CoreAdapter
            core_addresses = {r['ref']['object_id']:r['ref'] for r in CoreAdapter(self.views,self.guard)._records(deadline=deadline,max_bytes=max_bytes) if r['ref']['kind']=='archive_event'}
        projection_size=0
        for record in records:
            check_deadline(self.guard)
            if deadline is not None and time.monotonic()>deadline:
                raise TimeoutError('Workspace reference projection deadline')
            record['unresolved_references'] = []
            for reference in record['references']:
                target, available = None,False
                if reference['target_kind']=='NOTE' and reference['target_store_id']==self.binding.store_id and isinstance(reference['target_revision'],int) and reference['target_revision']>0:
                    target = addresses.get((reference['target_id'],reference['target_revision']))
                    available = target is not None
                    if target is None:
                        target = asdict(ArtifactRef(self.binding.view_id,'WORKSPACE',self.binding.store_id,'NOTE',reference['target_id'],reference['target_revision'],None,None))
                elif reference['target_kind']=='HISTORY_EVENT' and core_binding and reference['target_store_id']==core_binding.store_id:
                    target = core_addresses.get(reference['target_id'])
                    available = target is not None
                    if target is None:
                        target = asdict(ArtifactRef(core_binding.view_id,'CORE',core_binding.store_id,'archive_event',reference['target_id'],None,None,None))
                if target is None:
                    record['unresolved_references'].append({'reference':reference,'status':'UNRESOLVED_OR_UNSUPPORTED_ROUTE'})
                    continue
                claimed_hash = reference['target_sha256']
                qualification = {'original':reference['qualification'],'availability':'AVAILABLE' if available else 'UNAVAILABLE_OR_OUTSIDE_SELECTION',
                                 'claimed_target_sha256':claimed_hash,'digest_claim_match':None if claimed_hash is None else claimed_hash==target['content_sha256'],
                                 'meaning':'STRUCTURAL_REFERENCE_NOT_SEMANTIC_SUPPORT'}
                record['relations'].append({'source':record['ref'],'target':target,'label':reference['role'],
                                             'qualification':qualification,'origin':record['ref']})
            projection_size+=len(canonical(record))
            if max_bytes is not None and projection_size>max_bytes:
                raise ValueError('INDEX_LIMIT')
        return records

    def _inspect(self,ref):
        for record in self._records():
            current = ArtifactRef(**record['ref'])
            if (current.object_id,current.revision)==(ref.object_id,ref.revision):
                if ref.content_sha256 is not None and ref.content_sha256!=current.content_sha256:
                    raise ValueError('Exact Workspace content digest mismatch')
                return record
        return None

    def read(self,request):
        if self.guard is None:
            raise ValueError('Adapter requires journal-owned route guard')
        self.guard.authorize(request)
        action = request.action
        if isinstance(action.target,ArtifactRef) and action.target.store_kind!='WORKSPACE':
            raise ValueError('Workspace adapter target kind mismatch')
        if action.mode=='INVENTORY' and action.target.store_kind!='WORKSPACE':
            raise ValueError('Workspace adapter inventory kind mismatch')
        if action.kind=='INSPECT':
            record = self._inspect(action.target)
            return bounded_result(request,self.views,[record] if record else [],self.guard,status='OK' if record else 'UNAVAILABLE')
        if action.mode=='INVENTORY':
            return bounded_result(request,self.views,self._records(),self.guard)
        return result(request,self.views,[],status='INDEX_REQUIRED')

"""Exact observations through the existing Workspace journal and source owners."""
from __future__ import annotations
import copy,hashlib,json,re
from datetime import datetime
from pathlib import Path
from .method_memory import canonical,digest,read_json,owned,_check,note_ref,_sealed,_save
from .json_snapshot import read_json_snapshot

KINDS={'SOURCE_RETURNED','METHOD_EXECUTED','APPLICATION_REPORTED','USER_FEEDBACK'}
FIELDS={'schema','kind','receiver','turn_id','target_ref','actor','observed_at','operation_ref','evidence_refs','qualification'}
def record_memory_event(owner,event,operation_id):
    if not isinstance(event,dict) or set(event)-{'quote'}!=FIELDS or event.get('schema')!='LUMEN-MEMORY-USE-1' or event.get('kind') not in KINDS:raise ValueError('MEMORY_EVENT_SHAPE')
    if event['receiver']!=owner.chat_id or not isinstance(event['target_ref'],dict) or not event['target_ref']:raise ValueError('MEMORY_EVENT_SCOPE_OR_TARGET')
    for k in ('turn_id','actor','qualification'):
        if not isinstance(event[k],str) or not event[k].strip():raise ValueError('MEMORY_EVENT_TEXT')
    if datetime.fromisoformat(event['observed_at']).tzinfo is None:raise ValueError('MEMORY_EVENT_TIME')
    if not isinstance(event['evidence_refs'],list):raise ValueError('MEMORY_EVENT_EVIDENCE')
    if event['kind']=='METHOD_EXECUTED':
        ref=event['operation_ref']
        if not isinstance(ref,dict) or ref.get('kind')!='METHOD_COMPLETION' or not ref.get('path') or len(str(ref.get('sha256','')))!=64:raise ValueError('MEMORY_COMPLETION_REQUIRED')
    if event['kind'] in ('USER_FEEDBACK','APPLICATION_REPORTED') and (not event['evidence_refs'] or not isinstance(event.get('quote'),str) or not event['quote'].strip()):raise ValueError('MEMORY_PUBLIC_FEEDBACK_REQUIRED')
    if len(canonical(event))>16000:raise ValueError('MEMORY_EVENT_BOUND')
    owner.verify(event)
    body=canonical({'schema':'LUMEN-MEMORY-OBSERVATION-1','event_id':digest(event),'event':event}).decode('utf-8')
    result=owner.append(body,operation_id,event['actor']);saved=owner.read(result['entry_id'])
    if saved.get('body')!=body:raise ValueError('MEMORY_EVENT_READBACK')
    return {'entry_id':result['entry_id'],'event_id':digest(event),'readback_verified':True}

class WorkspaceEventOwner:
    def __init__(self,registry_path,chat_id):
        from .work_return import bound_workspace
        self.registry_path=Path(registry_path);self.chat_id=chat_id
        self.reg,self.ws,self.basis=bound_workspace(registry_path,chat_id);self.root=Path(self.reg['live_root']).resolve()
    def _scope(self):
        from .work_return import bound_workspace
        reg,ws,basis=bound_workspace(self.registry_path,self.chat_id)
        if reg!=self.reg or basis!=self.basis or ws.path!=self.ws.path:raise ValueError('MEMORY_OWNER_SCOPE_CHANGED')
    def verify(self,event):
        self._verify(event)
    def _verify(self,event,completion=None):
        self._scope()
        if event['kind']=='METHOD_EXECUTED':
            ref=event['operation_ref'];p=Path(ref['path'])
            if not p.is_absolute() or not p.is_relative_to(self.root):raise ValueError('MEMORY_RECEIPT_SCOPE')
            p=owned(self.root,p.relative_to(self.root));base=owned(self.root,'runtime/music-studio/methods/operations')
            if p.name!='owner-completion.json' or p.parent.parent!=base:raise ValueError('MEMORY_RECEIPT_SCOPE')
            completion=read_json_snapshot(p) if completion is None else completion
            if completion.raw_sha256!=ref['sha256']:raise ValueError('MEMORY_RECEIPT_CHANGED')
            receipt=_check(completion.value);job=_check(read_json(p.parent/'job.json'))
            if (receipt.get('schema')!='LUMEN-METHOD-COMPLETION-1' or receipt.get('job_fingerprint')!=digest(job)
                or receipt.get('operation_id')!=job.get('operation_id') or receipt.get('task_ref')!=job.get('task_ref')
                or receipt.get('method_ref')!=job.get('method_ref') or receipt.get('method_ref')!=event['target_ref']
                or p.parent.name!=hashlib.sha256(str(job.get('operation_id')).encode()).hexdigest()
                or job['task_ref']['chat_id']!=event['receiver'] or job['task_ref']['turn_id']!=event['turn_id']):raise ValueError('MEMORY_COMPLETION_BINDING')
            target=event['target_ref']
            if target.get('kind')!='NOTE' or target.get('store_id')!=self.ws.store_id:raise ValueError('MEMORY_METHOD_STORE_SCOPE')
            note=self.ws.get(target['object_id'],revision=target['revision'])
            if note_ref(note,self.ws.store_id)!=target:raise ValueError('MEMORY_METHOD_CHANGED')
            from .method_memory import validate_method
            method=validate_method(json.loads(note['body']))
            if method['method_id']!=job.get('method_id'):raise ValueError('MEMORY_METHOD_BINDING')
            responses=receipt.get('responses',[])
            if len(responses)!=len(job['owner_request']['steps']) or not responses:raise ValueError('MEMORY_OWNER_RESULT_UNCONFIRMED')
            for index,row in enumerate(responses):
                request=job['owner_request']['steps'][index]
                if row.get('request_sha256')!=digest(request):raise ValueError('MEMORY_OWNER_REQUEST_BINDING')
                response=row['response'];source=response.get('receipt',{});file=Path(source.get('path',''))
                operation=job['operation_id']+'-'+str(index)
                expected=owned(self.root,'runtime/music-studio/jobs/method-'+hashlib.sha256(operation.encode()).hexdigest()+'/response.json')
                if response.get('owner_operation_id')!=operation or file!=expected:raise ValueError('MEMORY_OWNER_OPERATION_BINDING')
                if not response.get('ok') or response.get('closure_verified') is not True or not file.is_absolute() or not file.is_relative_to(owned(self.root,'runtime/music-studio/jobs')):raise ValueError('MEMORY_OWNER_RESULT_UNCONFIRMED')
                file=owned(self.root,file.relative_to(self.root))
                snapshot=read_json_snapshot(file)
                if file.name!='response.json' or snapshot.raw_sha256!=source.get('sha256'):raise ValueError('MEMORY_OWNER_RECEIPT_CHANGED')
                closure=_check(read_json(file.with_name('method-closure.json')))
                if (closure.get('result')!=response or closure.get('response_sha256')!=digest(snapshot.value)
                    or closure.get('request_sha256')!=digest(request) or read_json(file.with_name('request.json'))!=request):raise ValueError('MEMORY_OWNER_CLOSURE_UNCONFIRMED')
        elif event['kind']=='SOURCE_RETURNED':
            ref=event['target_ref']
            if ref.get('kind')!='NOTE' or ref.get('store_id')!=self.ws.store_id:raise ValueError('MEMORY_SOURCE_SCOPE')
            note=self.ws.get(ref['object_id'],revision=ref['revision'])
            if note_ref(note,self.ws.store_id)!=ref:raise ValueError('MEMORY_SOURCE_CHANGED')
            source=event['operation_ref'] or {};path=Path(source.get('path',''))
            if source.get('kind')!='SOURCE_RETURN' or not path.is_absolute() or not path.is_relative_to(self.root):raise ValueError('MEMORY_SOURCE_RETURN_RECEIPT_REQUIRED')
            path=owned(self.root,path.relative_to(self.root))
            if path.parent!=owned(self.root,'runtime/memory-observations/returns'):raise ValueError('MEMORY_SOURCE_RETURN_RECEIPT_REQUIRED')
            snapshot=read_json_snapshot(path)
            if snapshot.raw_sha256!=source.get('sha256'):raise ValueError('MEMORY_SOURCE_RETURN_RECEIPT_REQUIRED')
            receipt=_check(snapshot.value)
            if receipt.get('receiver')!=self.chat_id or receipt.get('turn_id')!=event['turn_id'] or receipt.get('source_ref')!=ref or receipt.get('body_sha256')!=hashlib.sha256(note['body'].encode('utf-8')).hexdigest():raise ValueError('MEMORY_SOURCE_RETURN_BINDING')
        else:
            import importlib.util
            file=Path(__file__).resolve().parents[1]/'tools/continuity-handoffs/sources.py'
            spec=importlib.util.spec_from_file_location('lumen_memory_use_sources',file);module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
            found=False
            for ref in event['evidence_refs']:
                if ref.get('kind')!='PUBLIC_MESSAGE' or ref.get('chat_id')!=self.chat_id or ref.get('turn_id')!=event['turn_id']:continue
                if event['kind']=='USER_FEEDBACK' and ref.get('role')!='user':continue
                for record in module._exact_window(self.reg,ref):
                    if record.get('ref')==ref and record.get('complete') is True and event['quote'] in record.get('text',''):found=True
            if not found:raise ValueError('MEMORY_PUBLIC_EVIDENCE_UNCONFIRMED')
            # Card feedback already has its native-delivery gate in attention.py.
            # This explicit route handles method feedback only: completed owner,
            # exact method and an explicit name in the user's passage.
            ref=event['target_ref'];note=self.ws.get(ref.get('object_id',''),revision=ref.get('revision'))
            if note_ref(note,self.ws.store_id)!=ref:raise ValueError('MEMORY_TARGET_CHANGED')
            method=json.loads(note['body'])
            named=set(re.findall(r'(?<![\w.])music\.[A-Za-z_][A-Za-z0-9_]*(?![\w.])',event['quote']))
            if method.get('schema')!='LUMEN-METHOD-1' or named!={method['method_id']}:raise ValueError('MEMORY_FEEDBACK_TARGET_AMBIGUOUS')
            operation=event['operation_ref']
            if not isinstance(operation,dict) or operation.get('kind')!='METHOD_COMPLETION':raise ValueError('MEMORY_COMPLETION_REQUIRED')
            path=Path(operation.get('path',''))
            if not path.is_absolute() or not path.is_relative_to(self.root):raise ValueError('MEMORY_RECEIPT_SCOPE')
            path=owned(self.root,path.relative_to(self.root))
            if path.name!='owner-completion.json' or path.parent.parent!=owned(self.root,'runtime/music-studio/methods/operations'):raise ValueError('MEMORY_RECEIPT_SCOPE')
            completion=read_json_snapshot(path);proof=_check(completion.value)
            original=dict(event,kind='METHOD_EXECUTED',turn_id=proof['task_ref']['turn_id'])
            self._verify(original,completion)
    def _writer(self):
        from .controller_clock import HostClock
        from .workspace_controller_store import ControllerStore
        from .workspace_controller import WorkspaceController
        from .workspace_mcp import WorkspaceDispatcher
        return WorkspaceDispatcher(WorkspaceController(ControllerStore(self.ws.path,self.ws.store_id,clock=HostClock(clock_id='memory-observation-host-utc'))),owner='lumen-memory-observation-local')
    def append(self,body,operation_id,author):
        self._scope();result=self._writer().call('workspace_journal',{'operation':'append','author':author,'title':'Lumen memory observation','body':body,'operation_id':operation_id},metadata={'openai/session':self.chat_id});self._scope();return result
    def read(self,identifier):
        self._scope();return self._writer().call('workspace_journal',{'operation':'get','entry_id':identifier},metadata={'openai/session':self.chat_id})

def recent_observations(workspace,receiver,limit=8):
    """One bounded journal page; summaries inform review, never reward it."""
    limit=min(8,max(1,limit));rows=[];used=0
    with workspace.connection() as db:
        # Reuse the existing journal, not another transcript index or growing cache.
        values=db.execute('SELECT entry_id,body FROM (SELECT entry_id,title,body,recorded_at FROM workspace_diary_entry ORDER BY rowid DESC LIMIT 64) WHERE title=? ORDER BY recorded_at DESC,entry_id DESC LIMIT 33',('Lumen memory observation',)).fetchall()
    for row in values[:32]:
        if len(row['body'].encode('utf-8'))>16384:continue
        try:
            value=json.loads(row['body']);event=value['event']
            if value['schema']!='LUMEN-MEMORY-OBSERVATION-1' or value['event_id']!=digest(event) or event['receiver']!=receiver:continue
            item={k:copy.deepcopy(event[k]) for k in ('kind','receiver','turn_id','target_ref','actor','observed_at','operation_ref','qualification')}
            item.update(entry_id=row['entry_id'],event_id=value['event_id'])
            cost=len(canonical(item))
            if used+cost>6000:break
            rows.append(item);used+=cost
            if len(rows)>=limit:break
        except (ValueError,KeyError,TypeError):continue
    return {'observations':rows,'partial':True,'window':'Latest 64 journal entries; at most 8 matching observations','qualification':'Saved observations from the existing journal. Not fresh primary evidence, a reward, or proof of benefit; reopen cited operations before consequential conclusions.'}

def capture_source_return(owner,ref,turn_id,operation_id):
    """Optional explicit reading wrapper; the passive Workspace reader stays unchanged."""
    from datetime import timezone
    owner._scope();note=owner.ws.get(ref['object_id'],revision=ref['revision'])
    if note_ref(note,owner.ws.store_id)!=ref:raise ValueError('MEMORY_SOURCE_CHANGED')
    folder=owned(owner.root,'runtime/memory-observations/returns');folder.mkdir(parents=True,exist_ok=True)
    path=owned(folder,hashlib.sha256(operation_id.encode()).hexdigest()+'.json')
    body_sha=hashlib.sha256(note['body'].encode('utf-8')).hexdigest()
    if path.exists():
        receipt=_check(read_json(path))
        if (receipt['receiver'],receipt['turn_id'],receipt['source_ref'],receipt['body_sha256'])!=(owner.chat_id,turn_id,ref,body_sha):raise ValueError('MEMORY_RETURN_OPERATION_CONFLICT')
    else:
        receipt=_sealed({'schema':'LUMEN-SOURCE-RETURN-1','receiver':owner.chat_id,'turn_id':turn_id,'source_ref':ref,'body_sha256':body_sha,'observed_at':datetime.now(timezone.utc).isoformat()});_save(path,receipt)
    event={'schema':'LUMEN-MEMORY-USE-1','kind':'SOURCE_RETURNED','receiver':owner.chat_id,'turn_id':turn_id,'target_ref':ref,'actor':'Reviewer','observed_at':receipt['observed_at'],
        'operation_ref':{'kind':'SOURCE_RETURN','path':str(path),'sha256':hashlib.sha256(path.read_bytes()).hexdigest()},'evidence_refs':[ref],
        'qualification':'The existing Workspace reader returned this source to the explicit reading wrapper. Delivery to a model, application and benefit are not established.'}
    result=record_memory_event(owner,event,operation_id)
    return {'source':note,'observation':result}

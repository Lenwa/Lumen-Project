"""Revisioned method pointers and recoverable handoff to existing tool owners."""
from __future__ import annotations
import copy,hashlib,json,re,os
from datetime import datetime,timezone
from pathlib import Path,PurePosixPath
from uuid import uuid4
from .durable_files import publish_bytes
from .processing_lock import ProcessingLock

FIELDS={'schema','method_id','purpose','applies_when','inputs','prerequisites','owner_adapter','implementation_refs','source_refs','example','failure_cases','verification','recovery','evidence_state','supersedes'}
ADAPTERS={'music.inspect':('detail',),'music.revise':('save',),'music.render_measure':('render','measure')}
INPUTS={'music.inspect':{'project','revision'},'music.revise':{'project','revision','name','reason','edits'},'music.render_measure':{'project','revision'}}
EVIDENCE={'draft','source_checked','fixture_demonstrated','work_demonstrated','superseded'}
def canonical(value):return json.dumps(value,sort_keys=True,ensure_ascii=False,allow_nan=False,separators=(',',':')).encode('utf-8')
def digest(value):return hashlib.sha256(canonical(value)).hexdigest()
def read_json(path,limit=2*1024*1024):
    path=Path(path)
    if path.is_symlink():raise ValueError('METHOD_PATH_ALIAS')
    with path.open('rb') as f:raw=f.read(limit+1)
    if len(raw)>limit:raise ValueError('METHOD_INPUT_BOUND')
    def pairs(items):
        value={}
        for k,v in items:
            if k in value:raise ValueError('METHOD_DUPLICATE_KEY')
            value[k]=v
        return value
    return json.loads(raw.decode('utf-8-sig'),object_pairs_hook=pairs,parse_constant=lambda _:(_ for _ in ()).throw(ValueError('METHOD_NONFINITE')))
def checked_component(part):
    """Reject Win32 aliases before touching a filesystem, including on Linux."""
    devices={'CON','PRN','AUX','NUL','CLOCK$','CONIN$','CONOUT$'}
    base=part.split('.',1)[0].upper()
    if (part in ('.','..') or not part or part!=part.rstrip(' .') or any(ord(c)<32 or c in '<>:"|?*' for c in part)
        or base in devices or re.fullmatch(r'(?:COM|LPT)[1-9\u00b9\u00b2\u00b3]',base)):
        raise ValueError('METHOD_PATH_ALIAS_OR_DEVICE')
    return part

def owned(root,relative):
    root=Path(root).resolve();p=PurePosixPath(str(relative).replace('\\','/'))
    if p.is_absolute() or not p.parts or any(x in ('..','.') or ':' in x for x in p.parts):raise ValueError('METHOD_PATH_SCOPE')
    target=root
    for part in p.parts:
        checked_component(part)
        target=target/part
        if target.is_symlink() or (hasattr(target,'is_junction') and target.is_junction()):raise ValueError('METHOD_PATH_ALIAS')
    resolved=target.resolve()
    if not resolved.is_relative_to(root):raise ValueError('METHOD_PATH_SCOPE')
    if os.path.normcase(str(target.absolute()))!=os.path.normcase(str(resolved)):raise ValueError('METHOD_PATH_ALIAS')
    return target
def note_ref(note,store_id):
    return {'kind':'NOTE','store_id':store_id,'object_id':note['note_id'],'revision':note['revision_no'],'content_sha256':note['content_sha256']}
def validate_method(value):
    if not isinstance(value,dict) or set(value)-{'_ref'}!=FIELDS or value.get('schema')!='LUMEN-METHOD-1':raise ValueError('METHOD_SHAPE')
    if value['method_id'] not in ADAPTERS or value['owner_adapter']!=value['method_id']:raise ValueError('METHOD_OWNER')
    if not isinstance(value.get('inputs'),list) or any(not isinstance(x,str) for x in value['inputs']) or set(value['inputs'])!=INPUTS[value['method_id']]:raise ValueError('METHOD_INPUT_CONTRACT')
    if value['evidence_state'] not in EVIDENCE:raise ValueError('METHOD_EVIDENCE_STATE')
    for k in ('purpose','applies_when'):
        if not isinstance(value[k],str) or not value[k].strip():raise ValueError('METHOD_TEXT')
    for k in ('inputs','prerequisites','implementation_refs','source_refs','failure_cases','verification','recovery'):
        if not isinstance(value[k],list):raise ValueError('METHOD_FIELDS')
    if not value['implementation_refs'] or not isinstance(value['example'],dict):raise ValueError('METHOD_EXAMPLE_OR_CODE')
    if len(canonical(value))>32000:raise ValueError('METHOD_BODY_BOUND')
    return copy.deepcopy(value)
def implementation_status(method,bindings,cache=None):
    rows=[]
    missing=sorted(set(bindings.get('required_implementation_paths',[]))-{r.get('path') for r in method['implementation_refs'] if isinstance(r,dict)})
    for ref in method['implementation_refs']:
        if not isinstance(ref,dict) or set(ref)!={'path','sha256'} or not re.fullmatch('[0-9a-f]{64}',str(ref['sha256'])):raise ValueError('METHOD_IMPLEMENTATION_REF')
        p=owned(bindings['source_root'],ref['path'])
        stat=p.stat() if p.is_file() else None
        key=(str(p),stat.st_size,stat.st_mtime_ns,stat.st_ctime_ns) if stat else None
        if stat and stat.st_size>2*1024*1024:raise ValueError('METHOD_CODE_BOUND')
        if key and cache is not None and key in cache:actual=cache[key]
        else:
            actual=hashlib.sha256(p.read_bytes()).hexdigest() if stat else None
            if key and cache is not None:cache[key]=actual
        rows.append({'path':ref['path'],'expected':ref['sha256'],'actual':actual})
    return {'status':'MATCH' if not missing and all(x['actual']==x['expected'] for x in rows) else 'IMPLEMENTATION_CHANGED','files':rows,'missing_implementation_refs':missing}
def inspect_method(workspace,method_ref,bindings,*,code_cache=None):
    if method_ref.get('kind')!='NOTE' or method_ref.get('store_id')!=workspace.store_id:raise ValueError('METHOD_STORE_SCOPE')
    note=workspace.get(method_ref['object_id'])
    if note_ref(note,workspace.store_id)!=method_ref or note.get('deleted_at'):raise ValueError('METHOD_REVISION_CHANGED')
    value=validate_method(dict(json.loads(note['body']),_ref=method_ref))
    return {'method':value,'implementation':implementation_status(value,bindings,code_cache),'qualification':'Working procedure and dated evidence; no permission or guaranteed result.'}
def catalog_methods(workspace,catalog_ref,bindings):
    if catalog_ref.get('store_id')!=workspace.store_id or catalog_ref.get('kind')!='NOTE':raise ValueError('METHOD_STORE_SCOPE')
    note=workspace.get(catalog_ref['object_id'])
    if note_ref(note,workspace.store_id)!=catalog_ref or note.get('deleted_at'):raise ValueError('METHOD_CATALOG_CHANGED')
    body=json.loads(note['body'])
    if body.get('schema')!='LUMEN-METHOD-CATALOG-1' or not isinstance(body.get('methods'),list) or len(canonical(body))>32000:raise ValueError('METHOD_CATALOG_SHAPE')
    if len(body['methods'])>24:raise ValueError('METHOD_CATALOG_BOUND')
    cache={}
    methods=[inspect_method(workspace,ref,bindings,code_cache=cache) for ref in body['methods']]
    ids=[x['method']['method_id'] for x in methods]
    if len(set(ids))!=len(ids):raise ValueError('METHOD_CATALOG_DUPLICATE')
    return methods
def prepare_method_job(method,inputs,task_ref,bindings,*,operation_id=None):
    method=validate_method(method)
    ref=method.get('_ref')
    if (not isinstance(ref,dict) or ref.get('kind')!='NOTE' or not all(isinstance(ref.get(k),str) and ref[k] for k in ('store_id','object_id'))
            or type(ref.get('revision')) is not int or ref['revision']<1 or not re.fullmatch('[0-9a-f]{64}',str(ref.get('content_sha256','')))):raise ValueError('METHOD_SOURCE_REF')
    if method['evidence_state'] in ('draft','superseded'):raise ValueError('METHOD_REVIEW_REQUIRED')
    if implementation_status(method,bindings)['status']!='MATCH':raise ValueError('IMPLEMENTATION_CHANGED')
    if not isinstance(task_ref,dict) or not all(isinstance(task_ref.get(k),str) and task_ref[k] for k in ('chat_id','turn_id')):raise ValueError('METHOD_TASK_REF')
    if not isinstance(inputs,dict) or set(inputs)!=set(method['inputs']):raise ValueError('METHOD_UNKNOWN_INPUT')
    if not isinstance(inputs.get('project'),str) or len(inputs['project'])>240 or not re.fullmatch('(?:(?:shared|legacy):)?[A-Za-z0-9_-]+(?:/[A-Za-z0-9_-]+)*',inputs['project']):raise ValueError('METHOD_TARGET')
    if not isinstance(inputs.get('revision'),str) or not re.fullmatch('[A-Za-z0-9_-]{1,100}',inputs['revision']):raise ValueError('METHOD_TARGET')
    info=bindings['describe_project'](inputs['project'],inputs['revision'])
    if method['method_id']!='music.inspect' and not info.get('editable'):raise ValueError('METHOD_LEGACY_CAPABILITY')
    if method['method_id']=='music.revise':
        if not isinstance(inputs.get('name'),str) or not re.fullmatch('[A-Za-z0-9_-]{1,100}',inputs['name']) or inputs['name']==inputs['revision']:raise ValueError('METHOD_FRESH_REVISION')
        if not isinstance(inputs.get('reason'),str) or not inputs['reason'].strip() or not isinstance(inputs.get('edits'),list) or not inputs['edits']:raise ValueError('METHOD_REVISION_INPUTS')
    operation_id=operation_id or uuid4().hex
    if not isinstance(operation_id,str) or not re.fullmatch('[A-Za-z0-9_-]{1,100}',operation_id):raise ValueError('METHOD_OPERATION_ID')
    steps=[dict(copy.deepcopy(inputs),action=action) for action in ADAPTERS[method['method_id']]]
    job={'schema':'LUMEN-METHOD-JOB-1','operation_id':operation_id,'task_ref':copy.deepcopy(task_ref),'method_id':method['method_id'],'method_ref':copy.deepcopy(method.get('_ref')),'implementation_refs':copy.deepcopy(method['implementation_refs']),'checked_inputs':copy.deepcopy(inputs),'owner_request':{'owner':'music-studio','steps':steps}}
    job['sha256']=digest(job)
    return job
def _save(path,value):
    raw=canonical(value);publish_bytes(Path(path),raw,replace=Path(path).exists())
    if Path(path).read_bytes()!=raw:raise OSError('METHOD_READBACK')
def _sealed(value):return dict(value,sha256=digest(value))
def _check(value):
    if not isinstance(value,dict) or value.get('sha256')!=digest({k:v for k,v in value.items() if k!='sha256'}):raise ValueError('METHOD_RECEIPT_CHANGED')
    return value
def run_prepared_job(job,operation_store,execute,*,link_writer=None):
    """Owner work settles once; a failed metadata write can be retried separately."""
    # A changed retry is compared against its original operation before inspecting
    # the caller's changed envelope, so it cannot acquire a new execution identity.
    root=Path(operation_store);root.mkdir(parents=True,exist_ok=True)
    if root.is_symlink() or (hasattr(root,'is_junction') and root.is_junction()):raise ValueError('METHOD_PATH_ALIAS')
    ident=hashlib.sha256(str(job.get('operation_id')).encode()).hexdigest();folder=owned(root,ident);folder.mkdir(exist_ok=True)
    with ProcessingLock(folder/'owner.lock'):
        state_path=folder/'state.json';fingerprint=digest(job)
        state=_check(read_json(state_path)) if state_path.exists() else None
        if state and state['job_fingerprint']!=fingerprint:raise ValueError('OPERATION_CONFLICT')
        _check(job)
        if job.get('schema')!='LUMEN-METHOD-JOB-1' or job.get('method_id') not in ADAPTERS:raise ValueError('METHOD_JOB_SHAPE')
        steps=job['owner_request']['steps']
        if job['owner_request'].get('owner')!='music-studio' or [s.get('action') for s in steps]!=list(ADAPTERS[job['method_id']]):raise ValueError('METHOD_OWNER')
        if set(job.get('checked_inputs',{}))!=INPUTS[job['method_id']] or steps!=[dict(job['checked_inputs'],action=action) for action in ADAPTERS[job['method_id']]]:raise ValueError('METHOD_JOB_INPUT_BINDING')
        if state and state['status'] in ('HELD','FAILED','COMPLETE'):return state
        if state and state['status']=='EXECUTING':
            state.update(status='HELD',reason='OWNER_RESULT_UNCONFIRMED');state.pop('sha256',None);state=_sealed(state);_save(state_path,state);return state
        if state is None:
            state={'schema':'LUMEN-METHOD-RESULT-1','operation_id':job['operation_id'],'job_fingerprint':fingerprint,'task_ref':job['task_ref'],'method_ref':job['method_ref'],'status':'PREPARED','responses':[],'created_at':datetime.now(timezone.utc).isoformat()}
            _save(folder/'job.json',job)
        state.pop('sha256',None)
        for i,request in enumerate(steps[len(state['responses']):],start=len(state['responses'])):
            state.update(status='EXECUTING',step=i);_save(state_path,_sealed(state))
            try:response=execute(copy.deepcopy(request),job['operation_id']+'-'+str(i))
            except Exception as error:
                state.update(status='HELD',reason='OWNER_RESULT_UNCONFIRMED',error_type=type(error).__name__);_save(state_path,_sealed(state));return _sealed(state)
            _save(folder/f'response-{i}.json',_sealed({'request_sha256':digest(request),'response':response}))
            if not isinstance(response,dict) or response.get('closure_verified') is not True:
                state.update(status='HELD',reason='OWNER_CLOSURE_UNCONFIRMED');_save(state_path,_sealed(state));return _sealed(state)
            state['responses'].append({'request_sha256':digest(request),'response':response})
            if response.get('ok') is not True:
                state.update(status='FAILED',reason='OWNER_OPERATION_FAILED');_save(state_path,_sealed(state));return _sealed(state)
            state.update(status='OWNER_COMPLETE');_save(state_path,_sealed(state))
        completion={'schema':'LUMEN-METHOD-COMPLETION-1','operation_id':job['operation_id'],'job_fingerprint':fingerprint,'task_ref':job['task_ref'],'method_ref':job['method_ref'],'responses':state['responses'],'created_at':state['created_at']}
        completion=_sealed(completion);completion_path=folder/'owner-completion.json'
        if completion_path.exists() and read_json(completion_path)!=completion:raise ValueError('METHOD_COMPLETION_CHANGED')
        if not completion_path.exists():_save(completion_path,completion)
        state['completion_ref']={'kind':'METHOD_COMPLETION','path':str(completion_path.resolve()),'sha256':hashlib.sha256(completion_path.read_bytes()).hexdigest()}
        state.update(status='LINK_PENDING');_save(state_path,_sealed(state))
        if link_writer is not None:
            try:
                state['memory_link']=link_writer(copy.deepcopy(_sealed(state)));state.update(status='COMPLETE');state.pop('link_error_type',None)
            except Exception as error:state['link_error_type']=type(error).__name__
        state=_sealed(state);_save(state_path,state);return state

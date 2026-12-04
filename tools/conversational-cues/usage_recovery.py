"""Explicit operator recovery of bounded failed attention-call accounting.

Original job files and token gaps survive. Caller holds the existing worker lock.
This operation cannot publish, invoke a model or change review/source progress.
"""
import copy,hashlib,json,math,os,re
from datetime import date,datetime,timezone
from pathlib import Path

def reconcile(state,job,receipt,*,submitted_calls,closure,receipt_ref):
 rid=job['reservation']['reservation_id'];original=job.get('settlement');current=state.get('review_reservations',{}).get(rid)
 if not closure.get('verified') or any(state.get(k) for k in ('inflight','attention_inflight','handoff_inflight')):raise ValueError('USAGE_RECOVERY_LIVE_OR_UNCLOSED')
 if (job.get('kind')!='attention' or job.get('status')!='PAUSED_USAGE_UNKNOWN' or job.get('operation_id')!='attention-'+rid
     or 'plan' in job or receipt.get('publication') is not None or receipt.get('review_kind')!='attention'
     or receipt.get('status')!='PAUSED_USAGE_UNKNOWN' or job.get('result',{}).get('model_invoked') is not True):raise ValueError('USAGE_RECOVERY_FAILED_JOB_REQUIRED')
 usage=job['result'].get('usage',[])
 if (not isinstance(original,dict) or original.get('status')!='PAUSED_USAGE_UNKNOWN' or original.get('usage')!=usage
     or receipt.get('usage')!=usage or type(submitted_calls) is not int or not 1<=submitted_calls<=original.get('max_turns',0)<=3
     or submitted_calls!=len(usage) or state.get('calls',{}).get(original.get('day'),0)<submitted_calls):raise ValueError('USAGE_RECOVERY_CALL_ACCOUNTING')
 turns=[]
 for u in usage:
  if not isinstance(u.get('turn_id'),str) or not u['turn_id']:raise ValueError('USAGE_RECOVERY_UNKNOWN_SUBMISSION')
  end=datetime.fromisoformat(u['finished_at'].replace('Z','+00:00'))
  if end.tzinfo is None:raise ValueError('USAGE_RECOVERY_UNQUALIFIED_END')
  turns.append(u['turn_id'])
 if len(set(turns))!=len(turns):raise ValueError('USAGE_RECOVERY_DUPLICATE_TURN')
 if current and current.get('accounting_exception',{}).get('receipt')==receipt_ref:
  expected=copy.deepcopy(original);expected.update(status='FAILED_USAGE_INCOMPLETE',pause_automatic=False,
    accounting_exception={'receipt':receipt_ref,'token_totals':'INCOMPLETE','calls_accounted':submitted_calls})
  if current!=expected:raise ValueError('USAGE_RECOVERY_CHANGED_AFTER_SETTLEMENT')
  return copy.deepcopy(state)
 if current!=original or state.get('automatic_review_pause')!={'reason':'UNKNOWN_NATIVE_USAGE','reservation_id':rid}:raise ValueError('USAGE_RECOVERY_RESERVATION_CHANGED')
 result=copy.deepcopy(state);settled=result['review_reservations'][rid]
 settled.update(status='FAILED_USAGE_INCOMPLETE',pause_automatic=False,
   accounting_exception={'receipt':receipt_ref,'token_totals':'INCOMPLETE','calls_accounted':submitted_calls})
 result.pop('automatic_review_pause')
 if not isinstance(job.get('source_key'),str) or not job['source_key']:raise ValueError('USAGE_RECOVERY_SOURCE_KEY_REQUIRED')
 result.setdefault('usage_recovery_retired_sources',{})[job['source_key']]=receipt_ref
 return result

def apply(pilot,folder,reservation_id,*,closed_owner_receipt=None):
 from tracker import atomic_json
 root=pilot.runtime.resolve();folder=Path(folder).resolve()
 if folder.parent!=root/'jobs' or not re.fullmatch(r'job-\d+',folder.name):raise ValueError('USAGE_RECOVERY_JOB_SCOPE')
 def read(path):
  if path.is_symlink():raise ValueError('USAGE_RECOVERY_ALIAS')
  raw=path.read_bytes()
  if len(raw)>65536:raise ValueError('USAGE_RECOVERY_FILE_BOUND')
  return raw,json.loads(raw)
 raw,job=read(folder/'attention-job.json');rr,receipt=read(folder/'receipt.json')
 if not isinstance(reservation_id,str) or not re.fullmatch('[a-f0-9]{64}',reservation_id):raise ValueError('USAGE_RECOVERY_RESERVATION_ID')
 if job['reservation']['reservation_id']!=reservation_id:raise ValueError('USAGE_RECOVERY_EXACT_RESERVATION')
 count=job.get('call_limit',3);usage=job.get('result',{}).get('usage',[]);prompts=sorted(folder.glob('prompt-*.txt'))
 if len(prompts)!=len(usage) or [p.name for p in prompts]!=[f'prompt-{i}.txt' for i in range(1,len(usage)+1)] or len(usage)>count:raise ValueError('USAGE_RECOVERY_SUBMISSION_FILES')
 hashes={p.name:hashlib.sha256(p.read_bytes()).hexdigest() for p in prompts if not p.is_symlink()}
 if len(hashes)!=len(prompts):raise ValueError('USAGE_RECOVERY_PROMPT_ALIAS')
 if (folder/'publication.json').exists():raise ValueError('USAGE_RECOVERY_PREPARED_PUBLICATION')
 import psutil
 if (folder/'model-closure.json').exists():
  cr,closure=read(folder/'model-closure.json')
  if closure.get('closed') is not True or type(closure.get('pid')) is not int or psutil.pid_exists(closure['pid']):raise ValueError('USAGE_RECOVERY_HOST_NOT_PROVEN_CLOSED')
  proof={'verified':True,'basis':'RECORDED_MODEL_HOST_CLOSE','sha256':hashlib.sha256(cr).hexdigest()}
 else:
  if not closed_owner_receipt:raise ValueError('USAGE_RECOVERY_LEGACY_OWNER_EVIDENCE_REQUIRED')
  evidence=Path(closed_owner_receipt).resolve()
  if not evidence.is_relative_to(Path(pilot.c['research_config']).resolve().parents[1]):raise ValueError('USAGE_RECOVERY_EVIDENCE_SCOPE')
  er,attestation=read(evidence)
  if (attestation.get('schema')!='LUMEN-LEGACY-USAGE-RECONCILIATION-1' or attestation.get('reservation_id')!=reservation_id
      or attestation.get('job_sha256')!=hashlib.sha256(raw).hexdigest() or not attestation.get('authorization')):raise ValueError('USAGE_RECOVERY_JOB_BOUND_ATTESTATION_REQUIRED')
  owner_path=Path(attestation['owner_receipt']['path']).resolve()
  if not owner_path.is_relative_to(Path(pilot.c['research_config']).resolve().parents[1]) or owner_path==evidence:raise ValueError('USAGE_RECOVERY_OWNER_EVIDENCE_SCOPE')
  owner_raw,event=read(owner_path)
  if hashlib.sha256(owner_raw).hexdigest()!=attestation['owner_receipt']['sha256']:raise ValueError('USAGE_RECOVERY_OWNER_EVIDENCE_CHANGED')
  owners=[s for s in event.get('services',[]) if s.get('service')=='reviewer']
  if len(owners)!=1 or type(owners[0].get('pid')) is not int or psutil.pid_exists(owners[0]['pid']):raise ValueError('USAGE_RECOVERY_ORIGINAL_OWNER_NOT_ABSENT')
  if owners[0]['pid']!=attestation.get('owner_pid'):raise ValueError('USAGE_RECOVERY_FOREIGN_OWNER')
  for process in psutil.process_iter(['pid','name']):
   if (process.info['name'] or '').casefold() not in ('codex.exe','codex'):continue
   try:args=process.cmdline()
   except psutil.NoSuchProcess:continue
   except psutil.AccessDenied:raise ValueError('USAGE_RECOVERY_HOST_VISIBILITY_UNKNOWN')
   if 'app-server' in args and 'features.code_mode_host=false' in args:raise ValueError('USAGE_RECOVERY_ISOLATED_MODEL_HOST_PRESENT')
  proof={'verified':True,'basis':'OPERATOR_REVIEWED_RETIRED_OWNER','owner_pid':owners[0]['pid'],'evidence':str(evidence),'sha256':hashlib.sha256(er).hexdigest(),
         'qualification':'Job-bound operator reconciliation after controlled owner restart and no matching isolated model host observed; no native completion or exact token total is claimed.'}
 target=root/'usage-recoveries'/(reservation_id+'.json')
 ref=str(target);out=reconcile(pilot.state,job,receipt,submitted_calls=len(usage),closure=proof,receipt_ref=ref)
 record={'schema':'LUMEN-USAGE-RECOVERY-1','reservation_id':reservation_id,'job':str(folder),'job_sha256':hashlib.sha256(raw).hexdigest(),
   'receipt_sha256':hashlib.sha256(rr).hexdigest(),'prompt_sha256':hashes,'closure':proof,'calls_accounted':len(usage),'token_totals':'INCOMPLETE',
   'model_replay':False,'publication':False}
 if target.exists():
  _,saved=read(target)
  if saved!=record:raise ValueError('USAGE_RECOVERY_RECEIPT_CHANGED')
 else:atomic_json(target,record)
 if json.loads(target.read_bytes())!=record:raise ValueError('USAGE_RECOVERY_READBACK')
 pilot.state=out;pilot.save()
 if json.loads(pilot.state_path.read_bytes())!=out:raise ValueError('USAGE_RECOVERY_STATE_READBACK')
 return record


def reconcile_handoff(state,job,*,job_path,closure,receipt_ref):
 """Operator-only retirement of one charged, interrupted single-call draft.

 No native completion is inferred. Every other call on that day must reconcile,
 leaving exactly this one charged call. A different hold continues to hold.
 """
 from review_runtime import handoff_module
 rid=job['reservation']['reservation_id'];base=job['reservation'];key=job.get('source_key')
 if (closure.get('verified') is not True or job.get('status')!='RESERVED' or job.get('model_invoked') is not True
     or any(k in job for k in ('result','handoff','settlement','call_receipts'))
     or job.get('operation_id')!='handoff-backstop-'+rid or base.get('lane')!='handoff'
     or base.get('status')!='RESERVED' or base.get('request_id')!=key
     or job.get('source_packet',{}).get('draft_mode','quote_only') not in ('quote_only','source_lifecycle_v1')
     or key!=handoff_module().source_key(job['source_packet'])):raise ValueError('HANDOFF_RECOVERY_EXACT_INTERRUPTION_REQUIRED')
 current=state.get('review_reservations',{}).get(rid)
 expected=dict(base,model_invoked=True)
 settled=dict(expected,status='FAILED_USAGE_INCOMPLETE',pause_automatic=False,
     accounting_exception={'receipt':receipt_ref,'token_totals':'INCOMPLETE','calls_accounted':1})
 if current==settled:
  if (state.get('handoff_inflight')==job_path or state.get('handoff_source_attempts',{}).get(key)!='FAILED_USAGE_INCOMPLETE'
      or state.get('usage_recovery_retired_sources',{}).get(key)!=receipt_ref):raise ValueError('HANDOFF_RECOVERY_CHANGED_AFTER_SETTLEMENT')
  return copy.deepcopy(state)
 if (current!=expected or state.get('handoff_inflight')!=job_path
     or any(state.get(k) for k in ('inflight','attention_inflight'))):raise ValueError('HANDOFF_RECOVERY_LIVE_OR_CHANGED')
 error='ValueError: HANDOFF_MODEL_ATTEMPT_REQUIRES_INSPECTION; no automatic replay'
 block=state.get('review_block',{})
 if (state.get('status') not in ('error','blocked') or state.get('last_error') not in (None,error)
     or block and (block.get('reservation_id')!=rid or block.get('reason')!='HANDOFF_INTERRUPTED_REQUIRES_INSPECTION')):raise ValueError('HANDOFF_RECOVERY_UNRELATED_ERROR')
 day=base.get('day');charged=state.get('calls',{}).get(day);known=0;turns=set()
 if type(charged) is not int or charged<1:raise ValueError('HANDOFF_RECOVERY_CALL_ACCOUNTING')
 for other_id,other in state.get('review_reservations',{}).items():
  if other_id==rid or other.get('day')!=day:continue
  if other.get('status')=='RESERVED' or other.get('pause_automatic'):raise ValueError('HANDOFF_RECOVERY_OTHER_UNRESOLVED_CALL')
  usage=other.get('usage',[])
  if not isinstance(usage,list):raise ValueError('HANDOFF_RECOVERY_CALL_ACCOUNTING')
  for u in usage:
   turn=u.get('turn_id');end=datetime.fromisoformat(u.get('finished_at','').replace('Z','+00:00'))
   if not isinstance(turn,str) or not turn or turn in turns or end.tzinfo is None:raise ValueError('HANDOFF_RECOVERY_CALL_IDENTITY')
   turns.add(turn);known+=1
 if charged-known!=1:raise ValueError('HANDOFF_RECOVERY_CALL_ACCOUNTING')
 out=copy.deepcopy(state);out['review_reservations'][rid]=settled
 out.setdefault('handoff_source_attempts',{})[key]='FAILED_USAGE_INCOMPLETE'
 out.setdefault('usage_recovery_retired_sources',{})[key]=receipt_ref
 out['last_handoff_interruption_recovery']={'reservation_id':rid,'receipt':receipt_ref,
     'retired_active_work':out.pop('hub_active_work',None),'token_totals':'INCOMPLETE','model_replay':False,'publication':False}
 out.pop('handoff_inflight');out.pop('review_block',None)
 if out.get('automatic_review_pause',{}).get('reservation_id')==rid:out.pop('automatic_review_pause')
 out.update(status='ready',last_error=None);out.pop('last_error_details',None)
 return out


def handoff_recovery_target(root,reservation_id):
 directory=Path(root)/'usage-recoveries';target=directory/(reservation_id+'.json')
 if directory.is_symlink() or directory.resolve()!=directory or target.is_symlink() or target.resolve().parent!=directory:raise ValueError('HANDOFF_RECOVERY_RECEIPT_CUSTODY')
 return target


def apply_handoff(pilot,job_path,reservation_id,*,closed_owner_receipt):
 """Caller holds worker.lock; host-visible closure is rechecked before mutation."""
 from tracker import atomic_json
 import psutil
 root=pilot.runtime.resolve();path=Path(job_path)
 if (not re.fullmatch('[a-f0-9]{64}',reservation_id) or path.is_symlink()
     or path.resolve().parent!=root/'handoff-jobs' or path.name!=reservation_id+'.json'):raise ValueError('HANDOFF_RECOVERY_JOB_SCOPE')
 boundary=Path(pilot.c['research_config']).resolve().parents[1]
 def read_evidence(p,limit=65536):
  p=Path(p)
  if p.is_symlink() or not p.resolve().is_relative_to(boundary):raise ValueError('HANDOFF_RECOVERY_EVIDENCE_SCOPE')
  raw=p.read_bytes()
  if len(raw)>limit:raise ValueError('HANDOFF_RECOVERY_FILE_BOUND')
  return raw,json.loads(raw.decode('utf-8-sig'))
 raw,job=read_evidence(path,512*1024)
 if job['reservation']['reservation_id']!=reservation_id:raise ValueError('HANDOFF_RECOVERY_EXACT_RESERVATION')
 er,a=read_evidence(closed_owner_receipt)
 if (a.get('schema')!='LUMEN-HANDOFF-USAGE-RECONCILIATION-1' or a.get('reservation_id')!=reservation_id
     or a.get('job_sha256')!=hashlib.sha256(raw).hexdigest() or not a.get('authorization')):raise ValueError('HANDOFF_RECOVERY_JOB_BOUND_ATTESTATION_REQUIRED')
 owner_raw,owner=read_evidence(a['owner_receipt']['path'])
 if hashlib.sha256(owner_raw).hexdigest()!=a['owner_receipt']['sha256']:raise ValueError('HANDOFF_RECOVERY_OWNER_EVIDENCE_CHANGED')
 pid=owner.get('owner_pid')
 if (owner.get('schema')!='LUMEN-HANDOFF-OWNER-CLOSED-1' or owner.get('host_visible') is not True
     or owner.get('owner_absent') is not True or owner.get('isolated_model_hosts')!=[]
     or type(pid) is not int or pid<=0 or psutil.pid_exists(pid)):raise ValueError('HANDOFF_RECOVERY_OWNER_NOT_CLOSED')
 for process in psutil.process_iter(['pid','name']):
  if (process.info['name'] or '').casefold() not in ('codex.exe','codex'):continue
  try:args=process.cmdline()
  except psutil.NoSuchProcess:continue
  except psutil.AccessDenied:raise ValueError('HANDOFF_RECOVERY_HOST_VISIBILITY_UNKNOWN')
  if 'app-server' in args and 'features.code_mode_host=false' in args:raise ValueError('HANDOFF_RECOVERY_MODEL_HOST_PRESENT')
 target=handoff_recovery_target(root,reservation_id);ref=str(target)
 proof={'verified':True,'basis':'JOB_BOUND_OPERATOR_RECONCILIATION','owner_pid':pid,'owner_sha256':hashlib.sha256(owner_raw).hexdigest(),
     'evidence':str(Path(closed_owner_receipt).resolve()),'sha256':hashlib.sha256(er).hexdigest()}
 out=reconcile_handoff(pilot.state,job,job_path=str(path.resolve()),closure=proof,receipt_ref=ref)
 record={'schema':'LUMEN-HANDOFF-USAGE-RECOVERY-1','reservation_id':reservation_id,'job':str(path.resolve()),'job_sha256':hashlib.sha256(raw).hexdigest(),
     'source_key':job['source_key'],'closure':proof,'calls_accounted':1,'token_totals':'INCOMPLETE','model_replay':False,'publication':False}
 if target.exists():
  _,saved=read_evidence(target)
  if saved!=record:raise ValueError('HANDOFF_RECOVERY_RECEIPT_CHANGED')
 else:atomic_json(target,record)
 if json.loads(target.read_bytes())!=record:raise ValueError('HANDOFF_RECOVERY_RECEIPT_READBACK')
 pilot.state=out;pilot.save()
 if json.loads(pilot.state_path.read_bytes())!=out:raise ValueError('HANDOFF_RECOVERY_STATE_READBACK')
 return record


_GROWTH_ERROR='ValueError: Mismatched or unsuccessful completed turn'
_GROWTH_FILES={'failure.json','input-exposure.json','membership-basis.json','prompt-1.txt',
               'recent.json','source-context.json','usage.json'}

def _growth_bytes(path,limit=512*1024):
 if not path.is_file() or path.is_symlink() or path.resolve()!=path:raise ValueError('GROWTH_RECOVERY_FILE_CUSTODY')
 if path.stat().st_size>limit:raise ValueError('GROWTH_RECOVERY_FILE_BOUND')
 return path.read_bytes()

def _growth_time(value):
 stamp=datetime.fromisoformat(value)
 if stamp.tzinfo is None:raise ValueError('GROWTH_RECOVERY_TIME')
 return stamp

def _growth_turn(turn):
 return dict(turn,started_at=_growth_time(turn['started_at']),finished_at=_growth_time(turn['finished_at']))

def growth_closure(root,expected,*,inspector=None):
 """Validate the stopped native owner's own receipt, then observe host absence."""
 if inspector is None:
  import psutil as inspector
 control=json.loads(_growth_bytes(root/'control.json'))
 raw=_growth_bytes(root/'service.json');service=json.loads(raw)
 pid=expected.get('owner_pid');instance=expected.get('owner_instance')
 if (control.get('enabled') is not False or control.get('stop_requested') is not True
     or type(pid) is not int or pid<=0 or not re.fullmatch('[a-f0-9]{16}',instance or '')
     or service.get('pid')!=pid or service.get('instance')!=instance or service.get('stopped') is not True
     or service.get('heartbeat')!=0 or inspector.pid_exists(pid)):
  raise ValueError('GROWTH_RECOVERY_OWNER_NOT_CLOSED')
 stopped=_growth_time(service['stopped_at'])
 # The native child predates this maintenance command; refuse if a matching
 # app-server still exists or if its command line cannot be inspected.
 for proc in inspector.process_iter(['name']):
  if (proc.info.get('name') or '').casefold() not in ('codex','codex.exe'):continue
  try:args=proc.cmdline()
  except Exception as error:
   if type(error).__name__=='NoSuchProcess':continue
   raise ValueError('GROWTH_RECOVERY_HOST_VISIBILITY_UNKNOWN') from error
  if {'app-server','stdio://','features.hooks=true','features.memories=false','features.shell_tool=false'}<=set(args):
   raise ValueError('GROWTH_RECOVERY_NATIVE_HOST_PRESENT')
 return {'verified':True,'basis':'MATCHED_RETIRED_REVIEWER_AND_NO_CUE_MODEL_HOST','owner_pid':pid,
         'owner_instance':instance,'stopped_at':stopped.isoformat(),'sha256':hashlib.sha256(raw).hexdigest()}


_HARD_CLOSURE='MATCHED_HARD_EXIT_AND_NO_NATIVE_HOST'
_HARD_ACCEPTANCE='LUMEN-GROWTH-NATIVE-ACCEPTANCE-1'
_HARD_TERMINAL='LUMEN-GROWTH-NATIVE-TERMINAL-1'

def _growth_sidecar(root,directory,rid):
 if not re.fullmatch('[a-f0-9]{64}',rid or ''):raise ValueError('GROWTH_RECOVERY_EXACT_RESERVATION')
 home=root/directory;path=home/(rid+'.json')
 if root.resolve()!=root or home.resolve()!=home or path.resolve()!=path or home.is_symlink() or path.is_symlink():
  raise ValueError('GROWTH_RECOVERY_EVIDENCE_SCOPE')
 return path

def _save_growth_sidecar(root,directory,rid,value):
 from lumen_core.durable_files import write_once
 path=_growth_sidecar(root,directory,rid)
 # These records are tied to the native observation, not operator prose.
 raw=json.dumps(value,sort_keys=True,ensure_ascii=False,allow_nan=False).encode('utf-8')
 write_once(path,raw)
 return value

def _read_growth_sidecar(root,directory,rid):
 raw=_growth_bytes(_growth_sidecar(root,directory,rid),65536)
 value=json.loads(raw)
 if not isinstance(value,dict):raise ValueError('GROWTH_RECOVERY_EVIDENCE_SHAPE')
 return value,hashlib.sha256(raw).hexdigest()

def _growth_owner(root):
 owner=json.loads(_growth_bytes(root/'service.json',4096))
 if not isinstance(owner,dict):raise ValueError('GROWTH_RECOVERY_OWNER_SHAPE')
 return owner

def record_growth_acceptance(pilot,job,rid,thread,turn,native_pid):
 """Single first acknowledged native growth turn; called only inside the owner."""
 import psutil
 root=pilot.runtime.resolve();state=pilot.state
 slot=state.get('review_reservations',{}).get(rid,{})
 work=state.get('hub_active_work') or {};service=_growth_owner(root)
 if (service.get('pid')!=os.getpid() or service.get('stopped') or not service.get('heartbeat')
     or service.get('instance')!=getattr(pilot,'_serving_growth_owner',None)
     or not re.fullmatch('[a-f0-9]{16}',service.get('instance') or '')
     or job.resolve()!=job or job.parent!=root/'jobs' or state.get('inflight')!=str(job)
     or work.get('lane')!='growth' or work.get('kind')!='associations'
     or not re.fullmatch('[a-f0-9]{64}',work.get('source_cut') or '')
     or slot.get('status')!='RESERVED' or slot.get('lane')!='growth'
     or slot.get('reservation_id')!=rid or slot.get('request_id')!=str(job)
     or slot.get('model_invoked') is not True or slot.get('usage')
     or not isinstance(thread,str) or not re.fullmatch('[a-f0-9-]{36}',thread)
     or not isinstance(turn,str) or not re.fullmatch('[a-f0-9-]{36}',turn)
     or type(native_pid) is not int or not 0<native_pid or native_pid==os.getpid()):
  raise ValueError('GROWTH_RECOVERY_NATIVE_ACCEPTANCE_NOT_BOUND')
 worker=psutil.Process(os.getpid());native=psutil.Process(native_pid)
 if native.ppid()!=worker.pid or not native.is_running():
  raise ValueError('GROWTH_RECOVERY_NATIVE_CHILD_NOT_BOUND')
 return _save_growth_sidecar(root,'growth-native-acceptance',rid,dict(
   schema=_HARD_ACCEPTANCE,job=str(job),reservation_id=rid,source_cut=work['source_cut'],
   owner={'pid':worker.pid,'created_at':worker.create_time(),'instance':service['instance']},
   native_host={'pid':native.pid,'created_at':native.create_time()},
   thread_id=thread,turn_id=turn,call_ordinal=1,attempt_number=slot.get('attempt_number'),
   prompt_sha256=hashlib.sha256(_growth_bytes(job/'prompt-1.txt')).hexdigest(),
   accepted_at=datetime.now(timezone.utc).isoformat()))

def _exact_growth_terminal(turn,accepted):
 exact={'thread_id':accepted['thread_id'],'turn_id':accepted['turn_id'],'status':'failed',
        'reason':'WORKSPACE_ROUTING_DISCOVERY_FAILED'}
 return (turn.get('turn_id')==exact['turn_id'] and turn.get('native_terminal')==exact
         and turn.get('terminal_observed') is True and turn.get('completion_status')=='failed'
         and not turn.get('interrupt_requested') and turn.get('error')==_GROWTH_ERROR
         and turn.get('tokens')=={'status':'UNAVAILABLE','native':None,'delta':None}
         and _growth_time(turn['started_at'])<=_growth_time(accepted['accepted_at'])<=_growth_time(turn['finished_at']))

def record_growth_terminal(pilot,job,rid,turn):
 """Only the bound native receive/drain path may retain this exact terminal."""
 root=pilot.runtime.resolve();accepted,sha=_read_growth_sidecar(root,'growth-native-acceptance',rid)
 svc=_growth_owner(root)
 if (accepted.get('schema')!=_HARD_ACCEPTANCE or accepted.get('job')!=str(job)
     or accepted['owner']['pid']!=os.getpid() or svc.get('pid')!=os.getpid()
     or svc.get('instance')!=accepted['owner']['instance']
     or svc.get('instance')!=getattr(pilot,'_serving_growth_owner',None) or svc.get('stopped')):
  raise ValueError('GROWTH_RECOVERY_NATIVE_TERMINAL_NOT_BOUND')
 if not _exact_growth_terminal(turn,accepted):return False
 return _save_growth_sidecar(root,'growth-native-terminal',rid,dict(schema=_HARD_TERMINAL,
     accepted_sha256=sha,turn=turn))

def _hard_growth_lock(root,lock):
 from instance_lock import InstanceLock
 if (type(lock) is not InstanceLock or lock.path!=root/'worker.lock' or lock.path.is_symlink()
     or lock.stream is None or lock.stream.closed):
  raise ValueError('GROWTH_RECOVERY_WORKER_LOCK_REQUIRED')

def _hard_growth_control(root):
 raw=_growth_bytes(root/'control.json',4096)
 if json.loads(raw)!={'enabled':False,'stop_requested':True}:
  raise ValueError('GROWTH_RECOVERY_ADMISSION_NOT_CLOSED')
 return raw

def _hard_growth_closure(root,accepted,accepted_sha,inspector):
 raw=_growth_bytes(root/'service.json',4096);service=json.loads(raw)
 owner=accepted['owner'];native=accepted['native_host']
 if (service.get('pid')!=owner['pid'] or service.get('instance')!=owner['instance']
     or service.get('stopped') is True or type(service.get('heartbeat')) not in (int,float)
     or not math.isfinite(service['heartbeat']) or service['heartbeat']<owner['created_at']):
  raise ValueError('GROWTH_RECOVERY_HARD_OWNER_NOT_BOUND')
 def absence():
  for row in (owner,native):
   if (type(row.get('pid')) is not int or row['pid']<=0 or type(row.get('created_at')) not in (int,float)
       or not math.isfinite(row['created_at']) or row['created_at']<=0):
    raise ValueError('GROWTH_RECOVERY_PROCESS_IDENTITY')
   try:present=inspector.pid_exists(row['pid'])
   except Exception as error:raise ValueError('GROWTH_RECOVERY_HOST_VISIBILITY_UNKNOWN') from error
   # PID reuse is not permission to reconcile a historical owner.
   if present is not False:raise ValueError('GROWTH_RECOVERY_OWNER_OR_HOST_PRESENT')
 absence()
 try:
  for proc in inspector.process_iter(['name']):
   name=proc.info.get('name')
   if not isinstance(name,str):raise ValueError('GROWTH_RECOVERY_HOST_VISIBILITY_UNKNOWN')
   if name.casefold() not in ('codex','codex.exe'):continue
   try:args=proc.cmdline()
   except inspector.NoSuchProcess:continue
   if not isinstance(args,list) or not args:raise ValueError('GROWTH_RECOVERY_HOST_VISIBILITY_UNKNOWN')
   if {'app-server','stdio://','features.hooks=true','features.memories=false','features.shell_tool=false'}<=set(args):
    raise ValueError('GROWTH_RECOVERY_NATIVE_HOST_PRESENT')
 except ValueError:raise
 except Exception as error:raise ValueError('GROWTH_RECOVERY_HOST_VISIBILITY_UNKNOWN') from error
 absence()
 return dict(verified=True,basis=_HARD_CLOSURE,owner_pid=owner['pid'],owner_instance=owner['instance'],
             owner_created_at=owner['created_at'],native_host=native,accepted_sha256=accepted_sha,
             retained_service_sha256=hashlib.sha256(raw).hexdigest())

def _hard_growth_evidence(root,folder,rid,expected,state,lock):
 import psutil
 _hard_growth_lock(root,lock)
 control=_hard_growth_control(root)
 accepted,sha=_read_growth_sidecar(root,'growth-native-acceptance',rid)
 if (accepted.get('schema')!=_HARD_ACCEPTANCE or accepted.get('job')!=str(folder)
     or accepted.get('reservation_id')!=rid or accepted.get('call_ordinal')!=1
     or accepted['owner']['pid']!=expected.get('owner_pid') or accepted['owner']['instance']!=expected.get('owner_instance')
     or accepted.get('prompt_sha256')!=hashlib.sha256(_growth_bytes(folder/'prompt-1.txt')).hexdigest()
     or sha!=expected.get('accepted_sha256')
     or any(accepted.get(k)!=expected.get(k) for k in ('thread_id','turn_id','source_cut'))):
  raise ValueError('GROWTH_RECOVERY_NATIVE_ACCEPTANCE_NOT_BOUND')
 closure=_hard_growth_closure(root,accepted,sha,psutil)
 observed,terminal_sha=_read_growth_sidecar(root,'growth-native-terminal',rid)
 if (observed.get('schema')!=_HARD_TERMINAL or observed.get('accepted_sha256')!=sha
     or not _exact_growth_terminal(observed.get('turn',{}),accepted)):
  raise ValueError('GROWTH_RECOVERY_NATIVE_TERMINAL_NOT_BOUND')
 usage=json.loads(_growth_bytes(folder/'usage.json'))
 if usage.get('turns')!=[observed['turn']]:
  raise ValueError('GROWTH_RECOVERY_NATIVE_TERMINAL_CHANGED')
 closure['native_terminal_sha256']=terminal_sha
 slot=state.get('review_reservations',{}).get(rid,{})
 if slot.get('attempt_number')!=accepted.get('attempt_number'):
  raise ValueError('GROWTH_RECOVERY_RESERVATION_REQUIRED')
 # Do not persist a synthetic pause. Derive the existing reconciliation input
 # only for the charged, exact pre-loss RESERVED state with trusted terminal.
 if slot.get('status')=='RESERVED':
  pause={'reason':'UNKNOWN_NATIVE_USAGE','reservation_id':rid}
  if (state.get('status') not in ('reviewing','error') or slot.get('model_invoked') is not True
      or slot.get('usage') or slot.get('pause_automatic') is True
      or state.get('automatic_review_pause') not in (None,pause)
      or state.get('last_error') not in (None,_GROWTH_ERROR,'Unresolved paid growth turn; terminal and closure unconfirmed')):
   raise ValueError('GROWTH_RECOVERY_UNRELATED_OR_CHANGED_WORK')
  state=copy.deepcopy(state)
  state.update(status='error',last_error=_GROWTH_ERROR,automatic_review_pause=pause)
  state['review_reservations'][rid].update(status='PAUSED_USAGE_UNKNOWN',pause_automatic=True,usage=[observed['turn']])
 return state,closure,control

def reconcile_growth(state,folder,rid,*,expected,closure,receipt_ref):
 """Plan the explicit operator settlement; no in-process override."""
 return _reconcile_growth(state,folder,rid,expected=expected,closure=closure,receipt_ref=receipt_ref,
                          automatic=False)

def _reconcile_growth(state,folder,rid,*,expected,closure,receipt_ref,automatic):
 allowed='OWNED_NATIVE_CHILD_EXIT_OBSERVED' if automatic else 'MATCHED_RETIRED_REVIEWER_AND_NO_CUE_MODEL_HOST'
 if (closure.get('verified') is not True or closure.get('basis') not in ((allowed,) if automatic else (allowed,_HARD_CLOSURE))):
  raise ValueError('GROWTH_RECOVERY_CLOSURE_REQUIRED')
 if (folder.resolve()!=folder or folder.parent.resolve()!=folder.parent or not folder.is_dir()
     or not re.fullmatch(r'job-\d+(?:-attempt-\d+)?',folder.name) or not re.fullmatch('[a-f0-9]{64}',rid)):
  raise ValueError('GROWTH_RECOVERY_JOB_SCOPE')
 file_names={f.name for f in folder.iterdir()}
 if file_names not in (_GROWTH_FILES,_GROWTH_FILES-{'input-exposure.json'}):
  raise ValueError('GROWTH_RECOVERY_JOB_FILES')
 raw={name:_growth_bytes(folder/name) for name in sorted(file_names)}
 hashes={name:hashlib.sha256(value).hexdigest() for name,value in raw.items()}
 if hashes!=expected.get('files'):raise ValueError('GROWTH_RECOVERY_JOB_CHANGED')
 usage=json.loads(raw['usage.json']);failure=json.loads(raw['failure.json'])
 member=json.loads(raw['membership-basis.json']);recent=json.loads(raw['recent.json'])
 turn_rows=usage.get('turns')
 if not isinstance(turn_rows,list) or len(turn_rows)!=1:raise ValueError('GROWTH_RECOVERY_SINGLE_TURN')
 turn=_growth_turn(turn_rows[0]);cut=expected.get('source_cut')
 if (usage.get('schema')!='LUMEN-CUE-USAGE-1' or usage.get('status')!='UNAVAILABLE'
     or usage.get('token_totals') is not None or usage.get('thread_id')!=expected.get('thread_id')
     or not re.fullmatch(r'[0-9a-f-]{36}',usage.get('thread_id') or '')
     or turn.get('turn_id')!=expected.get('turn_id') or not re.fullmatch(r'[0-9a-f-]{36}',turn.get('turn_id') or '')
     or turn.get('terminal_observed') is not True or turn.get('completion_status')!='failed'
     or turn.get('tokens')!={'status':'UNAVAILABLE','native':None,'delta':None}
     or turn.get('error')!=_GROWTH_ERROR or failure.get('error')!=_GROWTH_ERROR
     or not turn['started_at']<=turn['finished_at']<=_growth_time(failure['at'])
     or 'stopped_at' in closure and _growth_time(closure['stopped_at'])<_growth_time(failure['at'])
     or turn.get('submitted_utf8_bytes')!=len(raw['prompt-1.txt'])
     or usage.get('submitted_utf8_bytes')!=len(raw['prompt-1.txt'])
     or usage.get('submitted_bytes_per_turn')!=[len(raw['prompt-1.txt'])]
     or not re.fullmatch('[a-f0-9]{64}',cut or '')):
  raise ValueError('GROWTH_RECOVERY_FAILED_TURN_REQUIRED')
 slots=state.get('review_reservations',{});slot=slots.get(rid,{})
 if (slot.get('reservation_id')!=rid or slot.get('request_id')!=str(folder) or slot.get('lane')!='growth'
     or type(slot.get('max_turns')) is not int or not 1<=slot['max_turns']<=3
     or slot.get('publication_receipt') is not None
     or len(slot.get('usage',[]))!=1 or _growth_turn(slot['usage'][0])!=turn):
  raise ValueError('GROWTH_RECOVERY_RESERVATION_REQUIRED')
 day=slot.get('day')
 exception={'receipt':receipt_ref,'token_totals':'INCOMPLETE','calls_accounted':1}
 progress=state.get('hub_progress',{});retired=progress.get('retired_growth_cuts',{})
 if slot.get('accounting_exception')==exception:
  matches=[entry for entry in retired.values() if entry.get('reservation_id')==rid]
  if (slot.get('status')!='FAILED_USAGE_INCOMPLETE' or slot.get('pause_automatic') is not False
      or len(matches)!=1 or matches[0].get('source_cut')!=cut or matches[0].get('status')!='attempted'
      or matches[0].get('receipt')!=receipt_ref or state.get('inflight')==str(folder)
      or state.get('automatic_review_pause',{}).get('reservation_id')==rid):
   raise ValueError('GROWTH_RECOVERY_SETTLEMENT_CHANGED')
  work=matches[0]['work']
 else:
  work=state.get('hub_active_work') or {}
  before=work.get('attempt_counts_before') or {}
  after=state.get('review_attempts',{});wanted_attempt=before.get(day,0)+1
  if (state.get('inflight')!=str(folder) or state.get('status')!='error' or state.get('last_error')!=_GROWTH_ERROR
      or any(state.get(key) for key in ('attention_inflight','handoff_inflight','review_block','publication_retry'))
      or state.get('automatic_review_pause')!={'reason':'UNKNOWN_NATIVE_USAGE','reservation_id':rid}
      or slot.get('status')!='PAUSED_USAGE_UNKNOWN' or slot.get('pause_automatic') is not True
      or any(s.get('status')=='RESERVED' or s.get('pause_automatic') for k,s in slots.items() if k!=rid)
      or work.get('lane')!='growth' or work.get('kind')!='associations' or work.get('source_cut')!=cut
      or not isinstance(member.get('basis'),dict) or not member['basis']
      or not isinstance(recent,list) or not recent or not any(isinstance(row,dict)
       and row.get('turn_id')==work.get('basis') and row.get('ref',{}).get('store_id')==work.get('chat_id') for row in recent)
      or work.get('service_day')!=day or work.get('attempts_before')!=before.get(day)
      or after!=dict(before,**{day:wanted_attempt}) or slot.get('attempt_number')!=wanted_attempt):
   raise ValueError('GROWTH_RECOVERY_UNRELATED_OR_CHANGED_WORK')
  calls=[u.get('turn_id') for s in slots.values() if s.get('day')==day for u in s.get('usage',[])]
  if (state.get('calls',{}).get(day)!=len(calls) or not all(isinstance(x,str) and x for x in calls)
      or len(set(calls))!=len(calls)):
   raise ValueError('GROWTH_RECOVERY_CALL_ACCOUNTING')
 receipt={'schema':'LUMEN-GROWTH-USAGE-RECOVERY-1','reservation_id':rid,'job':str(folder),
   'files':hashes,'thread_id':expected['thread_id'],'turn_id':expected['turn_id'],'work':work,
   'closure':closure,'calls_accounted':1,'token_totals':'INCOMPLETE','model_replay':False,'publication':False}
 if slot.get('accounting_exception')==exception:return copy.deepcopy(state),receipt
 from attention import _hub_key
 key=_hub_key(work);pending=progress.get('pending',{}).get(key)
 if (not pending or any(pending.get(k)!=work.get(k) for k in ('chat_id','lane','kind','source_cut','basis'))
     or progress.get('blocked',{}).get(key) or retired.get(key+':'+cut)):
  raise ValueError('GROWTH_RECOVERY_QUEUE_CHANGED')
 out=copy.deepcopy(state);out['review_reservations'][rid].update(
  status='FAILED_USAGE_INCOMPLETE',pause_automatic=False,accounting_exception=exception)
 out['hub_progress']['pending'].pop(key)
 out['hub_progress'].setdefault('retired_growth_cuts',{})[key+':'+cut]={
   'source_cut':cut,'status':'attempted','reservation_id':rid,'receipt':receipt_ref,'work':work}
 out.update(inflight=None,status='ready',last_error=None)
 for field in ('automatic_review_pause','hub_active_work','last_error_details'):out.pop(field,None)
 return out,receipt

def apply_growth(pilot,folder,rid,evidence,*,worker_lock=None):
 """Caller already holds the owner lock; no model, publication or database writes."""
 from tracker import atomic_json
 root=pilot.runtime.resolve();folder=Path(folder).absolute();evidence=Path(evidence).absolute()
 boundary=Path(pilot.c['research_config']).resolve().parents[1]
 if folder.parent!=root/'jobs' or not evidence.is_relative_to(boundary):
  raise ValueError('GROWTH_RECOVERY_EVIDENCE_SCOPE')
 attestation=_growth_bytes(evidence,64*1024);expected=json.loads(attestation)
 if (expected.get('schema')!='LUMEN-GROWTH-USAGE-ATTESTATION-1' or expected.get('reservation_id')!=rid
     or expected.get('job')!=str(folder) or not isinstance(expected.get('authorization'),str)
     or not expected['authorization'].strip()):
  raise ValueError('GROWTH_RECOVERY_JOB_BOUND_ATTESTATION_REQUIRED')
 hard='accepted_sha256' in expected
 if hard:
  current,closure,control=_hard_growth_evidence(root,folder,rid,expected,pilot.state,worker_lock)
 else:
  current=pilot.state;closure=growth_closure(root,expected)
 target=handoff_recovery_target(root,rid)
 new,receipt=reconcile_growth(current,folder,rid,expected=expected,closure=closure,receipt_ref=str(target))
 receipt['operator_attestation_sha256']=hashlib.sha256(attestation).hexdigest()
 def check_admission():
  if hard:
   _hard_growth_lock(root,worker_lock)
   if _hard_growth_control(root)!=control:raise ValueError('GROWTH_RECOVERY_ADMISSION_CHANGED')
   if hashlib.sha256(_growth_bytes(root/'service.json',4096)).hexdigest()!=closure['retained_service_sha256']:
    raise ValueError('GROWTH_RECOVERY_OWNER_CHANGED')
 check_admission()
 if not target.exists():atomic_json(target,receipt)
 if json.loads(_growth_bytes(target,64*1024))!=receipt:raise ValueError('GROWTH_RECOVERY_RECEIPT_READBACK')
 if new!=pilot.state:
  check_admission()
  pilot.state=new;pilot.save()
  if json.loads(pilot.state_path.read_bytes())!=new:raise ValueError('GROWTH_RECOVERY_STATE_READBACK')
 return receipt


def held_growth_reservation(state):
 """A crash after a paid growth call must not route its job back to inference."""
 work=state.get('hub_active_work') or {};where=state.get('inflight')
 if (not where or work.get('lane')!='growth' or work.get('kind')!='associations'
     or any(state.get(k) for k in ('attention_inflight','handoff_inflight','review_block','publication_retry'))
     or (Path(where)/'publication.json').exists() or (Path(where)/'finalization-checkpoint.json').exists()):
  return None
 matches=[slot for slot in state.get('review_reservations',{}).values()
          if slot.get('request_id')==where and slot.get('lane')=='growth']
 if len(matches)!=1:return None
 slot=matches[0]
 if slot.get('status')=='PAUSED_USAGE_UNKNOWN' or slot.get('status')=='RESERVED' and slot.get('model_invoked') is True:
  return slot
 return None


def mark_interrupted_growth(pilot,slot):
 # No retained terminal means no automatic settlement. Preserve charged work.
 expected={'reason':'UNKNOWN_NATIVE_USAGE','reservation_id':slot['reservation_id']}
 prior=pilot.state.get('automatic_review_pause')
 if prior is not None and prior!=expected or pilot.state.get('status')=='error' and prior==expected:return
 error=pilot.state.get('last_error') or 'Unresolved paid growth turn; terminal and closure unconfirmed'
 pilot.state.update(status='error',last_error=error,automatic_review_pause=expected)
 pilot.save()


def _growth_auto_proof(rows,thread,closure):
 if not isinstance(rows,list) or len(rows)!=1 or not isinstance(closure,dict):return None
 turn=rows[0];turn_id=turn.get('turn_id')
 terminal={'thread_id':thread,'turn_id':turn_id,'status':'failed','reason':'WORKSPACE_ROUTING_DISCOVERY_FAILED'}
 if (not isinstance(thread,str) or not re.fullmatch(r'[0-9a-f-]{36}',thread)
     or not isinstance(turn_id,str) or not re.fullmatch(r'[0-9a-f-]{36}',turn_id)
     or turn.get('native_terminal')!=terminal or turn.get('terminal_observed') is not True
     or turn.get('interrupt_requested') or turn.get('completion_status')!='failed'
     or turn.get('tokens')!={'status':'UNAVAILABLE','native':None,'delta':None} or turn.get('error')!=_GROWTH_ERROR
     or closure.get('closed') is not True or type(closure.get('pid')) is not int or closure['pid']<=0
     or type(closure.get('returncode')) is not int
     or _growth_time(closure['checked_at'])<_growth_time(turn['finished_at'])):
  return None
 return terminal


def record_auto_growth_evidence(pilot,job,rid,thread,closure):
 """Capture only from the live growth runner holding its worker lock."""
 import os
 from tracker import atomic_json
 state=pilot.state;slot=held_growth_reservation(state)
 if (not slot or slot.get('reservation_id')!=rid or slot.get('status')!='PAUSED_USAGE_UNKNOWN'
     or str(job)!=state.get('inflight') or job.parent!=pilot.runtime/'jobs' or job.resolve()!=job
     or state.get('automatic_review_pause')!={'reason':'UNKNOWN_NATIVE_USAGE','reservation_id':rid}
     or slot.get('auto_growth_evidence') is not None):
  return False
 if (slot.get('day') in state.get('growth_auto_retired_by_day',{})
     or not _growth_auto_proof(slot.get('usage'),thread,closure)):return False
 owner=json.loads(_growth_bytes(pilot.runtime/'service.json'))
 if (owner.get('pid')!=os.getpid() or owner.get('stopped') or not owner.get('heartbeat')
     or not re.fullmatch('[a-f0-9]{16}',owner.get('instance') or '')):return False
 names={p.name for p in job.iterdir()}
 if names-{'failure.json'} not in (_GROWTH_FILES-{'failure.json'},_GROWTH_FILES-{'failure.json','input-exposure.json'}):return False
 failure=job/'failure.json'
 if 'failure.json' not in names:
  atomic_json(failure,{'error':_GROWTH_ERROR,'at':datetime.now(timezone.utc).isoformat()})
 files={name:hashlib.sha256(_growth_bytes(job/name)).hexdigest() for name in sorted(names|{'failure.json'})}
 expected={'thread_id':thread,'turn_id':slot['usage'][0]['turn_id'],'source_cut':state['hub_active_work']['source_cut'],'files':files}
 slot['auto_growth_evidence']={'schema':'LUMEN-LIVE-GROWTH-FAILURE-1','expected':expected,'closure':copy.deepcopy(closure),
     'owner_pid':owner['pid'],'owner_instance':owner['instance']}
 state.update(status='error',last_error=_GROWTH_ERROR)
 return True


def settle_auto_growth(pilot):
 """Apply exact saved native proof; no model, receipt estimate or publication."""
 from tracker import atomic_json
 state=pilot.state;slot=held_growth_reservation(state)
 if not slot or state.get('status')!='error' or slot.get('status')!='PAUSED_USAGE_UNKNOWN':return False
 proof=slot.get('auto_growth_evidence');day=slot.get('day')
 if not isinstance(proof,dict) or proof.get('schema')!='LUMEN-LIVE-GROWTH-FAILURE-1':return False
 try:
  if date.fromisoformat(day).isoformat()!=day or day in state.get('growth_auto_retired_by_day',{}):return False
  expected=proof['expected'];closure=proof['closure'];rid=slot['reservation_id']
  if (type(proof['owner_pid']) is not int or proof['owner_pid']<=0
      or not re.fullmatch('[a-f0-9]{16}',proof['owner_instance'])
      or not _growth_auto_proof(slot['usage'],expected['thread_id'],closure)):return False
  target=handoff_recovery_target(pilot.runtime,rid);job=pilot.owned_job(state['inflight'])
  proof_receipt=dict(closure,verified=True,basis='OWNED_NATIVE_CHILD_EXIT_OBSERVED',owner_pid=proof['owner_pid'],
                     owner_instance=proof['owner_instance'])
  out,receipt=_reconcile_growth(state,job,rid,expected=expected,closure=proof_receipt,receipt_ref=str(target),automatic=True)
  out.setdefault('growth_auto_retired_by_day',{})[day]=rid
  out['last_automatic_growth_retirement']={'job':job.name,'reservation_id':rid,'day':day,
     'reason':'WORKSPACE_ROUTING_DISCOVERY_FAILED','receipt':str(target)}
  receipt.update(automatic=True,reservation_day=day,reason='WORKSPACE_ROUTING_DISCOVERY_FAILED')
  if not target.exists():atomic_json(target,receipt)
  if json.loads(_growth_bytes(target,64*1024))!=receipt:return False
 except (OSError,ValueError,TypeError,KeyError,AttributeError):
  return False
 pilot.state=out
 try:pilot.save()
 except BaseException:
  pilot.state=state
  raise
 if json.loads(pilot.state_path.read_bytes())!=out:raise ValueError('GROWTH_AUTO_STATE_READBACK')
 return True

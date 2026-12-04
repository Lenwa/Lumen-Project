"""Immutable public finalization input after completed, accounted native turns.

No inference, source acquisition, publication, accounting mutation or retry
policy lives here. A caller may resume only its existing deterministic adapter.
"""
import copy,hashlib,json,re,stat
from pathlib import Path
from lumen_core.durable_files import write_once

SCHEMA='LUMEN-CUE-FINALIZATION-CHECKPOINT-1'
NAME='finalization-checkpoint.json'
MAX_CHECKPOINT=4*1024*1024

def _canonical(value):
 return json.dumps(value,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False)

def _digest(value):return hashlib.sha256(_canonical(value).encode('utf-8')).hexdigest()

def _not_link(path):
 path=Path(path)
 for part in (path,*path.parents):
  if not part.exists() and not part.is_symlink():continue
  info=part.lstat()
  if stat.S_ISLNK(info.st_mode) or getattr(info,'st_file_attributes',0)&getattr(stat,'FILE_ATTRIBUTE_REPARSE_POINT',1024):raise ValueError('FINALIZATION_CUSTODY')

def _job(path):
 path=Path(path)
 if not path.is_absolute() or path.parent.name!='jobs' or not re.fullmatch(r'job-\d+(?:-attempt-\d+)?',path.name):raise ValueError('FINALIZATION_JOB_SCOPE')
 _not_link(path)
 if not path.is_dir() or path.resolve()!=path:raise ValueError('FINALIZATION_JOB_SCOPE')
 return path

def _read(job,name,maximum):
 path=job/name;_not_link(path)
 if not path.is_file():raise ValueError('FINALIZATION_ARTIFACT_MISSING:'+name)
 with path.open('rb') as stream:raw=stream.read(maximum+1)
 if len(raw)>maximum:raise ValueError('FINALIZATION_ARTIFACT_BOUND')
 try:value=json.loads(raw)
 except (ValueError,UnicodeError) as error:raise ValueError('FINALIZATION_ARTIFACT_JSON') from error
 if not isinstance(value,dict):raise ValueError('FINALIZATION_ARTIFACT_OBJECT')
 return value,hashlib.sha256(raw).hexdigest()

def _public(value,depth=0):
 if depth>80:raise ValueError('FINALIZATION_PAYLOAD_DEPTH')
 if isinstance(value,dict):
  if any(k in value for k in ('private_reasoning','chain_of_thought','reasoning_content','analysis')) or value.get('type') in ('reasoning','analysis','private_reasoning') or value.get('role')=='analysis':raise ValueError('FINALIZATION_PRIVATE_REASONING')
  for child in value.values():_public(child,depth+1)
 elif isinstance(value,list):
  for child in value:_public(child,depth+1)

def _usage(value):
 if not isinstance(value,dict) or value.get('schema')!='LUMEN-CUE-USAGE-1' or value.get('status')!='REPORTED':raise ValueError('FINALIZATION_USAGE_UNKNOWN')
 turns=value.get('turns')
 if not isinstance(turns,list) or not 1<=len(turns)<=3:raise ValueError('FINALIZATION_USAGE_UNKNOWN')
 seen=set()
 for turn in turns:
  if not isinstance(turn,dict) or turn.get('completion_status')!='completed' or not isinstance(turn.get('turn_id'),str) or not turn['turn_id'] or turn['turn_id'] in seen:raise ValueError('FINALIZATION_USAGE_INCOMPLETE')
  seen.add(turn['turn_id']);tokens=turn.get('tokens',{});delta=tokens.get('delta') if isinstance(tokens,dict) else None
  if not isinstance(tokens,dict) or tokens.get('status')!='REPORTED' or not isinstance(delta,dict) or any(type(delta.get(k)) is not int or delta[k]<0 for k in ('inputTokens','cachedInputTokens','outputTokens','totalTokens')):raise ValueError('FINALIZATION_USAGE_UNKNOWN')
  if delta['cachedInputTokens']>delta['inputTokens'] or delta['totalTokens']!=delta['inputTokens']+delta['outputTokens']:raise ValueError('FINALIZATION_USAGE_ARITHMETIC')
 submitted=value.get('submitted_bytes_per_turn')
 if not isinstance(submitted,list) or len(submitted)!=len(turns) or any(type(n) is not int or n<=0 for n in submitted) or sum(submitted)!=value.get('submitted_utf8_bytes'):raise ValueError('FINALIZATION_SUBMISSION_ACCOUNTING')
 return turns

def _accounting(value,job,turns,*,saved=None):
 if not isinstance(value,dict) or set(value)-{'reservation','calls','review_attempts'}:raise ValueError('FINALIZATION_ACCOUNTING_SHAPE')
 reservation=value.get('reservation')
 if (not isinstance(reservation,dict) or reservation.get('status')!='REVIEW_TURNS_FINISHED' or ('model_invoked' in reservation and reservation['model_invoked'] is not True)
     or reservation.get('pause_automatic') is not False or reservation.get('request_id')!=str(job) or reservation.get('usage')!=turns
     or not isinstance(reservation.get('reservation_id'),str) or not re.fullmatch('[0-9a-f]{64}',reservation['reservation_id'])):raise ValueError('FINALIZATION_ACCOUNTING_UNCERTAIN')
 if saved is not None and reservation!=saved.get('reservation'):raise ValueError('FINALIZATION_RESERVATION_CHANGED')
 for field in ('calls','review_attempts'):
  values=value.get(field,{})
  if not isinstance(values,dict) or any(not isinstance(day,str) or type(count) is not int or count<0 for day,count in values.items()):raise ValueError('FINALIZATION_COUNTER_SHAPE')
  if saved is not None and any(values.get(day,-1)<count for day,count in saved.get(field,{}).items()):raise ValueError('FINALIZATION_COUNTER_REGRESSION')
 return copy.deepcopy(value)

def _artifacts(job,usage,final):
 turns=_usage(usage);stored,usage_sha=_read(job,'usage.json',1024*1024)
 if stored!=usage:raise ValueError('FINALIZATION_USAGE_CHANGED')
 paths=sorted(p.name for p in job.iterdir() if re.fullmatch(r'model-\d+\.json',p.name))
 expected=['model-'+str(i)+'.json' for i in range(1,len(turns)+1)]
 if paths!=expected:raise ValueError('FINALIZATION_MODEL_SEQUENCE')
 artifacts={'usage.json':usage_sha};last=None
 for index,name in enumerate(expected):
  model,sha=_read(job,name,131072);artifacts[name]=sha;receipt=model.get('receipt',{})
  if not isinstance(receipt,dict) or receipt.get('turn_id')!=turns[index]['turn_id']:raise ValueError('FINALIZATION_MODEL_TURN')
  if usage.get('thread_id') and receipt.get('thread_id')!=usage['thread_id']:raise ValueError('FINALIZATION_MODEL_THREAD')
  if usage.get('model') and receipt.get('model')!=usage['model']:raise ValueError('FINALIZATION_MODEL_IDENTITY')
  last=model.get('output')
 if not isinstance(final,dict) or final.get('action') is not None or last!=final:raise ValueError('FINALIZATION_MODEL_FINAL_CHANGED')
 return artifacts

def save(job,payload,usage,model_final,*,accounting):
 """Create once after usage settlement; payload.final must be the public final.

 accounting is {reservation: exact settled reservation, calls?: day counts,
 review_attempts?: day counts}. No shared reservation means no safe checkpoint.
 """
 job=_job(job)
 if not isinstance(payload,dict) or payload.get('final')!=model_final:raise ValueError('FINALIZATION_PAYLOAD_FINAL')
 _public(payload);_public(model_final)
 artifacts=_artifacts(job,usage,model_final);account=_accounting(accounting,job,usage['turns'])
 core={'schema':SCHEMA,'job':str(job),'payload':copy.deepcopy(payload),'usage':copy.deepcopy(usage),'accounting':account,'artifacts':artifacts,'model_final_sha256':_digest(model_final),
       'qualification':'Exact retained public final and actor-visible adapter inputs. No inference replay, new source exposure, publication or spend.'}
 envelope=dict(core,checkpoint_sha256=_digest(core));raw=(_canonical(envelope)+'\n').encode('utf-8')
 if len(raw)>MAX_CHECKPOINT:raise ValueError('FINALIZATION_CHECKPOINT_BOUND')
 _not_link(job/NAME)
 write_once(job/NAME,raw)
 return load_checked(job,accounting=accounting)

def load_checked(job,*,accounting):
 """Reverify immutable inputs and same accounted turns before adapter-only work."""
 job=_job(job);envelope,_=_read(job,NAME,MAX_CHECKPOINT)
 if set(envelope)!={'schema','job','payload','usage','accounting','artifacts','model_final_sha256','qualification','checkpoint_sha256'} or envelope.get('schema')!=SCHEMA or envelope.get('job')!=str(job):raise ValueError('FINALIZATION_CHECKPOINT_SCOPE')
 core={k:v for k,v in envelope.items() if k!='checkpoint_sha256'}
 if _digest(core)!=envelope['checkpoint_sha256']:raise ValueError('FINALIZATION_CHECKPOINT_DIGEST')
 payload=envelope.get('payload');usage=envelope.get('usage')
 if not isinstance(payload,dict) or not isinstance(payload.get('final'),dict) or _digest(payload['final'])!=envelope['model_final_sha256']:raise ValueError('FINALIZATION_PAYLOAD_FINAL')
 _public(payload)
 artifacts=_artifacts(job,usage,payload['final'])
 if artifacts!=envelope['artifacts']:raise ValueError('FINALIZATION_ARTIFACT_CHANGED')
 _accounting(envelope['accounting'],job,usage['turns']);_accounting(accounting,job,usage['turns'],saved=envelope['accounting'])
 return copy.deepcopy(envelope)

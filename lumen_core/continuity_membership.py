"""Operational membership on existing publication custody; no model or History writes."""
import copy,hashlib,json,os,re
from datetime import datetime,timezone
from pathlib import Path
from .continuity_contract import canonical,digest
from .native_source import open_source, resolve_source_path, source_stat, read_source_header

META_KEYS=('id','cwd','timestamp','source','originator','cli_version','model_provider','parent_thread_id')
STATES={'ACTIVE','OPTED_OUT','SUSPENDED','PENDING_IDENTITY'}

class MembershipRevoked(ValueError):pass

def instant(value):
 if not isinstance(value,str):raise ValueError('QUALIFIED_TIME_REQUIRED')
 d=datetime.fromisoformat(value.replace('Z','+00:00'))
 if d.tzinfo is None:raise ValueError('QUALIFIED_TIME_REQUIRED')
 return d

def bounded(path,limit=4096):
 with Path(path).open('rb') as f:raw=f.read(limit+1)
 if len(raw)>limit:raise ValueError('MEMBERSHIP_SIZE_LIMIT')
 d=json.loads(raw)
 if not isinstance(d,dict):raise ValueError('MEMBERSHIP_OBJECT_REQUIRED')
 return d

def validate_policy(policy,registry=None):
 required={'schema','enabled','policy_epoch','activated_at','source_host_id','root','session_root','max_reconcile_members','authorization','membership_owner'}
 if not isinstance(policy,dict) or not required<=set(policy) or set(policy)-required-{'conversation_scope'} or policy['schema']!='LUMEN-HUB-POLICY-1':raise ValueError('HUB_POLICY_SHAPE')
 if type(policy['enabled']) is not bool or type(policy['policy_epoch']) is not int or policy['policy_epoch']<1:raise ValueError('HUB_POLICY_EPOCH')
 instant(policy['activated_at'])
 if 'conversation_scope' in policy:
  scope=policy['conversation_scope']
  if not isinstance(scope,dict) or set(scope)!={'mode','activated_at','authorization'} or scope['mode']!='all_local_codex':raise ValueError('HUB_CONVERSATION_SCOPE')
  if not isinstance(scope['authorization'],str) or not scope['authorization'].strip():raise ValueError('HUB_SCOPE_AUTHORIZATION')
  if instant(scope['activated_at'])<instant(policy['activated_at']):raise ValueError('HUB_SCOPE_ACTIVATION')
 if not all(isinstance(policy[k],str) and policy[k].strip() for k in ('source_host_id','root','session_root','authorization')):raise ValueError('HUB_POLICY_SCOPE')
 if not all(Path(policy[k]).is_absolute() for k in ('root','session_root')):raise ValueError('HUB_POLICY_PATH')
 if type(policy['max_reconcile_members']) is not int or not 1<=policy['max_reconcile_members']<=32:raise ValueError('HUB_RECONCILE_BOUND')
 owner=policy['membership_owner']
 if not isinstance(owner,dict) or set(owner)!={'principal','chat_id'} or not all(isinstance(v,str) and v.strip() for v in owner.values()):raise ValueError('MEMBERSHIP_OWNER_REQUIRED')
 if registry and registry.get('background_publisher'):
  worker=registry['background_publisher']
  if owner['principal'].strip().casefold()!=worker['principal'].strip().casefold() or owner['chat_id']!=worker['session_id']:raise ValueError('MEMBERSHIP_OWNER_MUST_USE_EXISTING_WORKER_CUSTODY')
 if registry and (Path(policy['root']).resolve()!=Path(registry['live_root']).resolve() or policy['source_host_id']!=registry['source_host_id']):raise ValueError('HUB_POLICY_FOREIGN_SCOPE')
 return copy.deepcopy(policy)

def all_local_codex(policy):
 return bool(policy.get('enabled') and policy.get('conversation_scope',{}).get('mode')=='all_local_codex')

def cwd_allowed(policy,cwd):
 if not isinstance(cwd,str) or not Path(cwd).is_absolute():return False
 return all_local_codex(policy) or os.path.normcase(os.path.abspath(cwd))==os.path.normcase(str(Path(policy['root']).resolve()))

def enrollment_path(reg,chat):
 """One native logical location; compression is storage, not another identity."""
 if not isinstance(chat,str) or not re.fullmatch(r'[A-Za-z0-9-]{1,80}',chat):raise ValueError('CHAT_ID')
 registered=reg['source_chats'].get(chat)
 if registered:return resolve_source_path(reg,chat,registered)
 paths={}
 for suffix in ('.jsonl','.jsonl.zst'):
  for path in Path(reg['hub_policy']['session_root']).glob('**/rollout-*'+chat+suffix):
   key=str(path)[:-4] if suffix.endswith('.zst') else str(path)
   paths.setdefault(key,path)  # Prefer an existing plain source over its adjacent compressed copy.
 if len(paths)!=1:raise ValueError('IDENTITY_PATH_PENDING')
 return next(iter(paths.values()))

def read_identity(path):
 p=Path(path)
 if not p.is_absolute() or p.is_symlink() or os.path.normcase(str(p.absolute()))!=os.path.normcase(str(p.resolve())):raise ValueError('IDENTITY_PATH_ALIAS')
 raw,physical=read_source_header(p,65537)
 if len(raw)>65536 or not raw.endswith(b'\n'):raise ValueError('IDENTITY_INCOMPLETE_OR_OVERSIZED')
 row=json.loads(raw)
 if not isinstance(row,dict) or row.get('type')!='session_meta' or not isinstance(row.get('payload'),dict):raise ValueError('NATIVE_IDENTITY_REQUIRED')
 return {'payload':row['payload'],'transcript_path':str(p),'file_bytes':physical.st_size,'header_bytes':len(raw)}

def member_key(host,chat,root):return digest([host,chat,str(Path(root).resolve())])
def ticket_path(reg,chat):return Path(reg['runtime_path'])/'members'/member_key(reg['source_host_id'],chat,reg['live_root'])/'ticket.json'
def consumer_path(reg,chat):return ticket_path(reg,chat).with_name('consumer.json')

def registered_source(reg,chat):
 """Retained identity is distinct from current acquisition permission."""
 if chat in reg['source_chats']:return copy.deepcopy(reg['source_chats'][chat])
 if 'hub_policy' in reg:
  t=_read_ticket(reg,chat)
  if t and t.get('publication_state')=='COMMITTED':return copy.deepcopy(t['source_binding'])
 raise ValueError('Unregistered public source chat')

def propose_member(policy,inventory_row,session_identity):
 validate_policy(policy);p=session_identity.get('payload',{});chat=inventory_row.get('id')
 bad='PENDING_IDENTITY'
 try:
  if not isinstance(chat,str) or not re.fullmatch(r'[A-Za-z0-9-]{1,80}',chat):raise ValueError('CHAT_ID')
  if inventory_row.get('source_host_id')!=policy['source_host_id'] or inventory_row.get('in_scope') is not True:raise ValueError('HOST_OR_DISCOVERY_SCOPE')
  path=Path(session_identity['transcript_path'])
  if path!=Path(inventory_row['transcript_path']) or not path.resolve().is_relative_to(Path(policy['session_root']).resolve()):raise ValueError('SESSION_ROOT')
  if p.get('id')!=chat or p.get('parent_thread_id') or p.get('source') not in ('vscode','cli','appServer'):raise ValueError('ORIGIN_OR_PARENT')
  if not cwd_allowed(policy,p.get('cwd')):raise ValueError('ROOT_OR_WORKTREE')
  activation=policy['activated_at']
  if Path(p['cwd']).resolve()!=Path(policy['root']).resolve():activation=policy['conversation_scope']['activated_at']
  born=instant(p['timestamp']);activated=instant(activation)
  if born>datetime.now(timezone.utc):raise ValueError('FUTURE_BIRTH')
 except (ValueError,TypeError,KeyError):
  return {'state':bad,'chat_id':chat,'reason':'NATIVE_SCOPE_OR_BIRTH_UNVERIFIED'}
 selected={k:p.get(k) for k in META_KEYS}
 source={'source_host_id':policy['source_host_id'],'transcript_path':str(path),'cwd':str(Path(p['cwd']).resolve()),
         'session_metadata_sha256':hashlib.sha256(json.dumps(selected,sort_keys=True,ensure_ascii=False).encode()).hexdigest()}
 cut={'policy_activated_at':activation,'session_born_at':p['timestamp'],
      'offset':0 if born>=activated else session_identity['file_bytes'],
      'status':'POST_ACTIVATION_NEW_CHAT' if born>=activated else 'BASELINED_NOT_REVIEWED'}
 result={'schema':'LUMEN-HUB-MEMBERSHIP-1','policy_epoch':policy['policy_epoch'],'member_epoch':1,
  'member_key':member_key(policy['source_host_id'],chat,policy['root']),'chat_id':chat,
  'host_id':policy['source_host_id'],'root':str(Path(policy['root']).resolve()),'source_binding':source,
  'operation':'join','state':'ACTIVE','activation_cut':cut,'reason':'Verified ordinary local chat under Operator-authorized policy',
  'author':'Reviewer / existing membership owner','effective_at':activation,'previous_event_ref':None}
 result['event_id']=digest(result)
 return result

def validate_event(event,reg):
 fields={'schema','event_id','policy_epoch','member_epoch','member_key','chat_id','host_id','root','source_binding','operation','state','activation_cut','reason','author','effective_at','previous_event_ref'}
 if not isinstance(event,dict) or set(event)!=fields or event['schema']!='LUMEN-HUB-MEMBERSHIP-1':raise ValueError('MEMBERSHIP_EVENT_SHAPE')
 if event['event_id']!=digest({k:v for k,v in event.items() if k!='event_id'}):raise ValueError('MEMBERSHIP_EVENT_DIGEST')
 if event['state'] not in STATES or {'join':'ACTIVE','resume':'ACTIVE','opt_out':'OPTED_OUT','suspend':'SUSPENDED'}.get(event['operation'])!=event['state']:raise ValueError('MEMBERSHIP_EVENT_STATE')
 policy=validate_policy(reg['hub_policy'],reg)
 if event['host_id']!=reg['source_host_id'] or Path(event['root']).resolve()!=Path(reg['live_root']).resolve() or event['policy_epoch']!=policy['policy_epoch']:raise ValueError('MEMBERSHIP_SCOPE')
 if type(event['member_epoch']) is not int or event['member_epoch']<1 or event['member_key']!=member_key(event['host_id'],event['chat_id'],event['root']):raise ValueError('MEMBERSHIP_MEMBER_EPOCH')
 instant(event['effective_at'])
 if len(canonical(event).encode())>3400 or not event['reason'] or not event['author']:raise ValueError('MEMBERSHIP_EVENT_BOUND')
 return copy.deepcopy(event)

def _read_ticket(reg,chat):
 p=ticket_path(reg,chat)
 if not p.exists():return None
 t=bounded(p)
 if t.get('ticket_sha256')!=digest({k:v for k,v in t.items() if k!='ticket_sha256'}):raise ValueError('TICKET_DIGEST')
 if t.get('chat_id')!=chat or t.get('member_key')!=member_key(reg['source_host_id'],chat,reg['live_root']) or t.get('host_id')!=reg['source_host_id'] or t.get('root')!=str(Path(reg['live_root']).resolve()):raise ValueError('TICKET_SCOPE')
 return t

def delivery_decision(reg,chat,*,basis=None):
 try:
  t=_read_ticket(reg,chat)
  if t and t['state']!='ACTIVE':return {'status':t['state'],'ticket':t}
  if t and t.get('publication_state')!='COMMITTED':return {'status':'PUBLICATION_PENDING'}
  policy=reg.get('hub_policy',{})
  if policy:validate_policy(policy,reg)
  if t and policy and not cwd_allowed(policy,t['source_binding'].get('cwd')):return {'status':'OUT_OF_SCOPE'}
  if t and (not policy or t['policy_epoch']!=policy.get('policy_epoch')):return {'status':'STALE_POLICY'}
  if basis is not None and t and basis!={k:t[k] for k in ('policy_epoch','member_epoch','event_ref')}:return {'status':'REVOKED_HELD'}
  if policy.get('enabled'):
   if t:return {'status':'ACTIVE','ticket':t,'basis':{k:t[k] for k in ('policy_epoch','member_epoch','event_ref')}}
   return {'status':'LEGACY' if chat in reg['allowed_receiving_chat_ids'] else 'HUB_ENROLLMENT_PENDING'}
  if chat in reg['allowed_receiving_chat_ids']:
   result={'status':'LEGACY'}
   if t:result.update(ticket=t,basis={k:t[k] for k in ('policy_epoch','member_epoch','event_ref')})
   return result
  return {'status':'NOT_ALLOWED'}
 except (OSError,ValueError,KeyError,TypeError):return {'status':'INVALID_TICKET'}

def background_source_allowed(reg,chat):
 """Writer scope follows committed membership only after explicit opt-in."""
 binding=reg.get('background_publisher',{})
 if binding.get('source_mode')=='eligible_members':
  return bool(reg.get('hub_policy',{}).get('enabled') and delivery_decision(reg,chat)['status']=='ACTIVE')
 return chat in binding.get('source_chat_ids',[])

def require_scope(reg,chat,basis=None):
 d=delivery_decision(reg,chat,basis=basis)
 if d['status'] not in ('ACTIVE','LEGACY'):raise MembershipRevoked('REVOKED_HELD:'+d['status'])
 if basis is None and d.get('ticket',{}).get('member_epoch',1)>1:raise MembershipRevoked('REVOKED_HELD:UNBOUND_OLD_OPERATION')
 return d.get('basis')

def write_ticket(reg,event,event_ref,*,pending=False):
 from .continuity_store import atomic_json
 p=ticket_path(reg,event['chat_id']);old=_read_ticket(reg,event['chat_id'])
 if old and (old['member_epoch']>event['member_epoch'] or old['policy_epoch']>event['policy_epoch']):return
 if old and old['member_epoch']==event['member_epoch'] and old['event_id']!=event['event_id']:raise ValueError('MEMBERSHIP_EPOCH_CONFLICT')
 t={k:event[k] for k in ('chat_id','host_id','root','member_key','policy_epoch','member_epoch','state','source_binding','activation_cut','event_id')}
 t.update(schema='LUMEN-HUB-TICKET-1',event_ref=event_ref,publication_state='PENDING' if pending else 'COMMITTED')
 t['ticket_sha256']=digest(t)
 if len((json.dumps(t,ensure_ascii=False,indent=2)+'\n').encode())>4096:raise ValueError('TICKET_SIZE_LIMIT')
 atomic_json(p,t)

def change_member(reg,chat,operation,*,author,reason,now):
 t=_read_ticket(reg,chat)
 if t is None and operation in ('opt_out','suspend'):
  path=enrollment_path(reg,chat)
  e=propose_member(reg['hub_policy'],{'id':chat,'source_host_id':reg['source_host_id'],'transcript_path':str(path),'in_scope':True},read_identity(path))
  if e['state']!='ACTIVE':raise ValueError('IDENTITY_PENDING')
  e.update(operation=operation,state='OPTED_OUT' if operation=='opt_out' else 'SUSPENDED',author=author,reason=reason,effective_at=now)
  e.pop('event_id');e['event_id']=digest(e);return validate_event(e,reg)
 if not t or t['publication_state']!='COMMITTED':raise ValueError('EXACT_MEMBERSHIP_REQUIRED')
 if operation not in ('opt_out','suspend','resume'):raise ValueError('EXPLICIT_TRANSITION_REQUIRED')
 e={'schema':'LUMEN-HUB-MEMBERSHIP-1',**{k:t[k] for k in ('policy_epoch','member_key','chat_id','host_id','root','source_binding','activation_cut')}}
 e.update(member_epoch=t['member_epoch']+1,operation=operation,state={'opt_out':'OPTED_OUT','suspend':'SUSPENDED','resume':'ACTIVE'}[operation],
          author=author,reason=reason,effective_at=now,previous_event_ref=t['event_ref'])
 e['policy_epoch']=reg['hub_policy']['policy_epoch']
 if operation=='resume':
  identity=read_identity(resolve_source_path(reg,chat,t['source_binding']))
  e['activation_cut']={**t['activation_cut'],'offset':identity['file_bytes'],'status':'EXPLICIT_RESUME_BASELINE_NOT_REVIEWED','resumed_at':now}
 e['event_id']=digest(e);return validate_event(e,reg)

def consumer_custody(reg,chat):
 from contextlib import contextmanager
 from .continuity_store import InstanceLock
 from .controller_storage import DatabaseBusy
 @contextmanager
 def held():
  lock=InstanceLock(consumer_path(reg,chat).with_suffix('.lock'))
  try:lock.__enter__()
  except RuntimeError as error:raise DatabaseBusy('CONTINUITY_CONSUMER_BUSY') from error
  try:yield
  finally:lock.__exit__(None,None,None)
 return held()

def capture_completions(reg,chat,*,max_scan_bytes=8*1024*1024):
 # Publication takes publication -> consumer. A capture takes consumer only;
 # it never waits for publication or Workspace custody while holding this lock.
 with consumer_custody(reg,chat):return _capture_completions(reg,chat,max_scan_bytes=max_scan_bytes)

def _capture_completions(reg,chat,*,max_scan_bytes=8*1024*1024):
 """Bounded incremental metadata scan, preserving a new chat's first completion.

 Long non-event bodies are skipped incrementally, including across scan boundaries.
 The watcher queue is never edited; source bodies never enter the consumer state.
 """
 from .continuity_store import atomic_json
 scope=delivery_decision(reg,chat)
 if scope['status']!='ACTIVE':raise ValueError('REVOKED_HELD:'+scope['status'])
 t=scope['ticket'];basis=scope['basis'];p=consumer_path(reg,chat)
 state=bounded(p,32768) if p.exists() else {'schema':'LUMEN-HUB-CONSUMER-1','chat_id':chat,'basis':basis,
    'baseline':t['activation_cut'],'offset':t['activation_cut']['offset'],'skipping_line':False,'pending':[]}
 if state['basis']!=basis:
  # New explicit opt-in starts a new acquisition epoch; old pending evidence stays.
  archive=p.with_name('consumer-epoch-'+digest(state['basis'])+'.json')
  if not archive.exists():atomic_json(archive,state)
  state={'schema':'LUMEN-HUB-CONSUMER-1','chat_id':chat,'basis':basis,'baseline':t['activation_cut'],
         'offset':t['activation_cut']['offset'],'skipping_line':False,'pending':[]}
 path=resolve_source_path(reg,chat,t['source_binding']);identity=read_identity(path)
 payload=identity['payload'];selected={k:payload.get(k) for k in META_KEYS}
 if hashlib.sha256(json.dumps(selected,sort_keys=True,ensure_ascii=False).encode()).hexdigest()!=t['source_binding']['session_metadata_sha256']:raise ValueError('NATIVE_IDENTITY_CHANGED')
 if identity['file_bytes']<state['offset']:raise ValueError('SOURCE_TRUNCATED')
 if identity['file_bytes']==state['offset']:
  # Baseline an old source without expanding its entire compressed history.
  # Header identity/size is metadata; it does not validate or review the body.
  require_scope(reg,chat,basis=basis)
  state.update(scan_status='CAPACITY_PENDING' if len(state['pending'])>=128 else 'AT_RECORDED_END',source_bytes_remaining=0)
  atomic_json(p,state);return copy.deepcopy(state)
 budget=min(max(1024,max_scan_bytes),8*1024*1024);read_bytes=0
 with open_source(path) as f:
  f.seek(state['offset'])
  while read_bytes<budget and len(state['pending'])<128:
   begin=f.tell();limit=min(2*1024*1024,budget-read_bytes);raw=f.readline(limit);read_bytes+=len(raw)
   if not raw:break
   if state['skipping_line']:
    state['offset']=f.tell();state['skipping_line']=not raw.endswith(b'\n');continue
   if not raw.endswith(b'\n'):
    # A physical budget split is not an oversized row classification. Only known
    # non-event bodies may be skipped. Required/unknown metadata is revisited.
    prefix=raw[:1024].decode('utf-8',errors='replace')
    kind=re.match(r'^\s*\{\s*(?:"timestamp"\s*:\s*"(?:[^"\\]|\\.)*"\s*,\s*)?"type"\s*:\s*"([a-z_]+)"\s*[,}]',prefix)
    if kind and kind.group(1) in ('compacted','response_item','turn_context','session_meta') and f.tell()<source_stat(path).st_size:
     state['skipping_line']=True;state['offset']=f.tell();continue
    state['offset']=begin
    state['metadata_gap']={'code':'INCOMPLETE_OR_OVER_BOUNDED_METADATA_ROW','source_byte':begin,'row_limit_bytes':2*1024*1024}
    break
   state.pop('metadata_gap',None)
   state['offset']=f.tell()
   try:r=json.loads(raw)
   except (ValueError,UnicodeDecodeError):continue
   if not isinstance(r,dict) or r.get('type')!='event_msg' or not isinstance(r.get('payload'),dict):continue
   q=r['payload']
   if q.get('type')=='task_complete' and isinstance(q.get('turn_id'),str) and q['turn_id'] not in {x['id'] for x in state['pending']}:
    state['pending'].append({'id':q['turn_id'],'status':'completed','source_end_byte':f.tell(),'qualification':'Native completion metadata only; source reading/publication not claimed.'})
 if delivery_decision(reg,chat,basis=basis)['status']!='ACTIVE':raise ValueError('REVOKED_HELD:AFTER_ACQUISITION')
 state['scan_status']='CAPACITY_PENDING' if len(state['pending'])>=128 else ('SCAN_PENDING' if state['offset']<source_stat(path).st_size else 'AT_RECORDED_END')
 state['source_bytes_remaining']=max(0,source_stat(path).st_size-state['offset'])
 if len((json.dumps(state,ensure_ascii=False,indent=2)+'\n').encode())>32768:raise ValueError('CONSUMER_CAPACITY_PENDING')
 atomic_json(p,state);return copy.deepcopy(state)

def reconcile_members(reg,watcher,catalog,compile_cache,*,now=None):
 """One existing owner's bounded deterministic tick, independent of model state."""
 from .continuity_store import atomic_json
 now=now or datetime.now(timezone.utc).isoformat();policy=reg.get('hub_policy',{})
 if not policy.get('enabled'):return {'status':'DISABLED','model_calls':0}
 validate_policy(policy,reg)
 if Path(watcher.get('workspace','')).resolve()!=Path(reg['live_root']).resolve() or not watcher.get('last_success_at') or abs((instant(now)-instant(watcher['last_success_at'])).total_seconds())>600:return {'status':'WATCHER_PENDING','model_calls':0}
 marker=Path(reg['runtime_path'])/'hub-reconcile.json';progress=bounded(marker,32768) if marker.exists() else {'cursor':0}
 # Recover the existing owner's frozen membership reservation independently of
 # inventory presence; an archived member must not strand the shared publisher.
 reservation=Path(reg['runtime_path'])/'reservation.json'
 if reservation.exists():
  reserved=bounded(reservation);saved=catalog._load(catalog._path(reserved['operation_id']))
  if saved.get('kind')=='MEMBERSHIP':
   try:catalog.recover(saved['operation_id'],compile_cache)
   except RuntimeError as e:
    if str(e)!='A checker already owns this runtime; leave its state intact':raise
    return {'status':'PUBLICATION_PENDING','operation_id':saved['operation_id'],'model_calls':0}
 rows=[(chat,row) for chat,row in sorted(watcher.get('threads',{}).items()) if row.get('in_scope') is True]
 done=[];gaps=[];count=min(len(rows),policy['max_reconcile_members'])
 for n in range(count):
  chat,row=rows[(progress['cursor']+n)%len(rows)]
  if not re.fullmatch(r'[A-Za-z0-9-]{1,80}',chat):gaps.append({'chat':chat,'status':'INVALID_ID'});continue
  try:
   pending_path=ticket_path(reg,chat).with_name('pending-operation.json')
   if pending_path.exists():
    pending=bounded(pending_path)
    frozen=catalog._load(catalog._path(pending['operation_id']))
    if frozen.get('kind')!='MEMBERSHIP' or frozen.get('prepared_sha256')!=pending['prepared_sha256']:raise ValueError('MEMBERSHIP_RECOVERY_BINDING')
    catalog.recover(pending['operation_id'],compile_cache)
   ticket=_read_ticket(reg,chat)
   if ticket is None:
    path=enrollment_path(reg,chat)
    p=propose_member(policy,{'id':chat,'source_host_id':reg['source_host_id'],'transcript_path':str(path),'in_scope':True},read_identity(path))
    if p['state']!='ACTIVE':raise ValueError(p['reason'])
    catalog.publish_membership(p,'hub-join-'+p['event_id'],compile_cache)
   decision=delivery_decision(reg,chat)
   consumer=capture_completions(reg,chat) if decision['status']=='ACTIVE' else None
   done.append({'chat':chat,'status':decision['status'],
                'consumer_scan_status':consumer['scan_status'] if consumer else None,
                'pending_completed_count':len(consumer['pending']) if consumer else 0})
  except (OSError,ValueError,KeyError,TypeError) as e:gaps.append({'chat':chat,'status':'PENDING','reason':str(e)[:200]})
  except RuntimeError as e:
   if str(e)!='A checker already owns this runtime; leave its state intact':raise
   gaps.append({'chat':chat,'status':'PENDING','reason':'PUBLICATION_BUSY'})
 progress={'schema':'LUMEN-HUB-RECONCILE-1','cursor':(progress['cursor']+count)%max(1,len(rows)),
           'at':now,'inventory_count':len(rows),'processed':done,'gaps':gaps,'model_calls':0}
 atomic_json(marker,progress);return progress

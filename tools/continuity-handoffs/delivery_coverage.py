"""Bounded native packet coverage driven by the existing completion watcher.

No inference, source-body copies, completion acknowledgments or publisher writes.
The ledger is a rebuildable latest-observation view, not an archive of all turns.
"""
import copy
import json
import sys
import time
from datetime import datetime,timezone
from pathlib import Path
from lumen_core.continuity_contract import canonical,digest,validate_registry
from lumen_core.continuity_membership import delivery_decision,registered_source
from lumen_core.processing_lock import ProcessingLock,ProcessingBusy

HERE=Path(__file__).resolve().parent
for entry in (HERE,HERE.parent/'continuation-checker'):
    if str(entry) not in sys.path:sys.path.insert(0,str(entry))
from tracker import atomic_json

MAX_BYTES=1024*1024
MAX_MEMBERS=256
MAX_PER_SCAN=4
MAX_ATTEMPTS=3


def observe_completed_packets(*args):
    # Foreground status readers must not import/acquire native source readers.
    from native_delivery import observe_completed_packets as observe
    return observe(*args)


def _binding(reg):
    return {'workspace':str(Path(reg['live_root']).resolve()),'source_host_id':reg['source_host_id'],
            'project_id':reg['project_id']}


def _path(reg):return Path(reg['runtime_path'])/'delivery-coverage.json'


def _load(reg):
    path=_path(reg)
    if not path.exists():return dict(schema='LUMEN-DELIVERY-COVERAGE-1',**_binding(reg),members={},cursor=None)
    if path.is_symlink():raise ValueError('DELIVERY_LEDGER_ALIAS')
    with path.open('rb') as f:raw=f.read(MAX_BYTES+1)
    if len(raw)>MAX_BYTES:raise ValueError('DELIVERY_LEDGER_BOUND')
    value=json.loads(raw)
    if (value.get('schema')!='LUMEN-DELIVERY-COVERAGE-1' or any(value.get(k)!=v for k,v in _binding(reg).items())
            or not isinstance(value.get('members'),dict) or len(value['members'])>MAX_MEMBERS
            or digest({k:v for k,v in value.items() if k!='sha256'})!=value.get('sha256')):raise ValueError('DELIVERY_LEDGER_BINDING')
    return value


def _scope_binding(reg,chat,scope):
    source=registered_source(reg,chat)
    return digest({'basis':scope.get('basis'),'source':source})


def _target(chat,state):
    """Baseline latest once, then the existing queue's ordered successors."""
    anchor=chat.get('anchor')
    if not anchor:return None
    last=state.get('last_turn')
    waiting=[row['id'] for row in chat.get('waiting',[]) if isinstance(row,dict) and isinstance(row.get('id'),str)]
    if not last:
        if state.get('adoption_anchor'):return state['adoption_anchor']
        after=state.get('baseline_waiting_count',0)
        return waiting[after] if len(waiting)>after else anchor
    if last in waiting:
        pos=waiting.index(last)+1
        return waiting[pos] if pos<len(waiting) else (anchor if anchor!=last else None)
    # A baseline anchor need not be in the waiting queue. Only process successors
    # detected since adoption; old queue entries are not retroactively certified.
    if anchor==last:return None
    after=state.get('baseline_waiting_count',0)
    return waiting[after] if len(waiting)>after else anchor


def tick(registry,snapshot,*,clock=None):
    reg=validate_registry(registry);stamp=time.time() if clock is None else clock
    if not reg['enabled']:return {'status':'DISABLED','inspected':0}
    if snapshot.get('workspace')!=_binding(reg)['workspace']:raise ValueError('WATCHER_SCOPE')
    root=Path(reg['runtime_path']);root.mkdir(parents=True,exist_ok=True)
    with ProcessingLock(root/'delivery-coverage.lock'):
        ledger=_load(reg);members=ledger['members'];eligible=[];active=set()
        threads=snapshot.get('threads',{})
        for chat,metadata in sorted(threads.items()):
            if not metadata.get('in_scope'):continue
            scope=delivery_decision(reg,chat)
            if scope['status'] not in ('ACTIVE','LEGACY'):continue
            active.add(chat);binding=_scope_binding(reg,chat,scope)
            state=members.get(chat)
            if state is None or state.get('scope_binding')!=binding:
                state=members[chat]={'scope_binding':binding,'membership_basis':scope.get('basis'),
                    'status':'PENDING_INSPECTION' if metadata.get('anchor') else 'WAITING_FOR_FIRST_TURN',
                    'baseline_waiting_count':len(metadata.get('waiting',[])),
                    'adoption_anchor':metadata.get('anchor'),
                    'coverage_scope':'LATEST_AT_ADOPTION_THEN_OBSERVED_COMPLETIONS; not a historical delivered cut',
                    'use_status':'NOT_ASSESSED'}
            target=state.get('pending',{}).get('turn_id') or _target(metadata,state)
            if target and state['status']=='WAITING_FOR_FIRST_TURN':state['status']='PENDING_INSPECTION'
            if target and stamp>=state.get('pending',{}).get('retry_at',0):eligible.append((chat,target,scope))
        # Forget only no-longer-scoped members when the bounded derived view fills.
        if len(members)>MAX_MEMBERS:
            for chat in list(members):
                if chat not in active:del members[chat]
                if len(members)<=MAX_MEMBERS:break
        if len(members)>MAX_MEMBERS:raise ValueError('DELIVERY_MEMBER_CAPACITY')
        cursor=ledger.get('cursor') or ''
        eligible.sort(key=lambda item:(item[0]<=cursor,item[0]))
        inspected=0
        for chat,target,scope in eligible[:MAX_PER_SCAN]:
            state=members[chat];attempts=state.get('pending',{}).get('attempts',0)+1
            try:
                receipt=observe_completed_packets(reg,chat,target)
                state.update(status=receipt['status'],receipt=receipt,attempts=attempts,last_turn=target,
                             observed_at=datetime.fromtimestamp(stamp,timezone.utc).isoformat())
                state.pop('pending',None)
                if 'gap' in state:state['last_inspection_gap']=state.pop('gap')
                state['inspected_count']=state.get('inspected_count',0)+1
            except (OSError,ValueError,KeyError,TypeError,AttributeError,RecursionError,ProcessingBusy) as error:
                # Never persist arbitrary exception text, which may contain source
                # content. The native target is the exact route for investigation.
                code=str(error).split(':',1)[0] if isinstance(error,ValueError) else type(error).__name__
                code=code if code.replace('_','').isalnum() and len(code)<=80 else type(error).__name__
                state.update(status='INSPECTION_GAP',attempts=attempts,gap={'turn_id':target,'reason':code},
                             observed_at=datetime.fromtimestamp(stamp,timezone.utc).isoformat())
                if attempts<MAX_ATTEMPTS:state['pending']={'turn_id':target,'attempts':attempts,'retry_at':stamp+(60 if attempts==1 else 300)}
                else:
                    state.pop('pending',None);state['last_turn']=target
                    state['exhausted_count']=state.get('exhausted_count',0)+1
            # An opt-out or changed binding during read must never become a fresh
            # observation under a newly issued permission epoch.
            final=delivery_decision(reg,chat,basis=scope.get('basis'))
            if final['status'] not in ('ACTIVE','LEGACY') or _scope_binding(reg,chat,final)!=state['scope_binding']:
                del members[chat]
            ledger['cursor']=chat;inspected+=1
        ledger['checked_at']=datetime.fromtimestamp(stamp,timezone.utc).isoformat()
        ledger.pop('sha256',None);ledger['sha256']=digest(ledger)
        if len(canonical(ledger).encode())>MAX_BYTES:raise ValueError('DELIVERY_LEDGER_BOUND')
        atomic_json(_path(reg),ledger,compact=True)
        return {'status':'CHECKED','inspected':inspected,'tracked':len(members),
                'pending_retries':sum('pending' in s for s in members.values()),'checked_at':ledger['checked_at']}


def read_receiver(registry,chat):
    """Small prior-turn view only. This function never scans or writes sources."""
    reg=validate_registry(registry);scope=delivery_decision(reg,chat)
    if scope['status'] not in ('ACTIVE','LEGACY'):return None
    state=_load(reg)['members'].get(chat)
    if not state or state.get('scope_binding')!=_scope_binding(reg,chat,scope):return None
    receipt=state.get('receipt',{})
    result={k:copy.deepcopy(state[k]) for k in ('status','last_turn','observed_at','attempts','gap','last_inspection_gap','coverage_scope','use_status') if k in state}
    if receipt and state['status']!='INSPECTION_GAP':
        result.update(turn_id=receipt['turn_id'],observation_id=receipt.get('observation_id'),
                      layers=copy.deepcopy(receipt.get('layers',{})),native_ref=copy.deepcopy(receipt.get('native_ref')))
    result['reader_route']='tools/continuity-handoffs/delivery_coverage.py:read_receiver'
    result['qualification']='Previous completed-turn observation; not proof of this entry, all history, use, or benefit.'
    if delivery_decision(reg,chat,basis=scope.get('basis'))['status'] not in ('ACTIVE','LEGACY'):return None
    return result

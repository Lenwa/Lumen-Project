"""Optional cache-only handoff reader. No database, source scan or mutation."""
import hashlib,importlib.util,json,sys,time
from pathlib import Path
from datetime import datetime,timezone


def bounded(path,limit):
    with Path(path).open('rb') as f:raw=f.read(limit+1)
    if len(raw)>limit:raise ValueError('SIZE_LIMIT')
    value=json.loads(raw.decode('utf-8'))
    if not isinstance(value,dict):raise ValueError('OBJECT_REQUIRED')
    return value



def membership_scope(reg,chat,*,basis=None):
    root=Path(__file__).resolve().parents[2]
    if str(root) not in sys.path:sys.path.insert(0,str(root))
    from lumen_core.continuity_membership import delivery_decision
    return delivery_decision(reg,chat,basis=basis)

def render_handoff_packet(packet,delivery_id):
    body=json.dumps(packet,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False)
    result=(f"\nLUMEN_HANDOFFS_V1 session_id={packet['chat_id']} generation={packet['cache_generation']} delivery_id={delivery_id} packet_sha256={hashlib.sha256(body.encode('utf-8')).hexdigest()}\n"
            +body+'\nEND LUMEN_HANDOFFS_V1\n')
    if len(result.encode('utf-8'))>6144:raise ValueError('RENDERED_PACKET_LIMIT')
    return result


def add_delivery_coverage(reg,packet):
    """Optional read-only previous-turn observation; selected cards keep priority."""
    import copy
    try:
        folder=Path(__file__).resolve().parents[2]/'tools/continuity-handoffs'
        if str(folder) not in sys.path:sys.path.insert(0,str(folder))
        from delivery_coverage import read_receiver
        status=read_receiver(reg,packet['chat_id'])
        if not status:return packet
        candidate=copy.deepcopy(packet);candidate['last_recorded_delivery']=status
        try:render_handoff_packet(candidate,'00000000-0000-0000-0000-000000000000')
        except ValueError:
            # Keep a small exact local return route when full per-layer hashes do
            # not fit. Never evict a selected card to advertise an observation.
            small={k:status[k] for k in ('status','turn_id','observed_at','observation_id','reader_route') if k in status}
            small['details_omitted']=True
            small['qualification']='Prior turn only; use not assessed.'
            candidate['last_recorded_delivery']=small
            try:render_handoff_packet(candidate,'00000000-0000-0000-0000-000000000000')
            except ValueError:
                candidate['last_recorded_delivery']={k:status[k] for k in ('status','reader_route')}
                render_handoff_packet(candidate,'00000000-0000-0000-0000-000000000000')
        return candidate
    except (OSError,ValueError,KeyError,TypeError,AttributeError,RecursionError):return packet


def read_handoffs(config,session_id,prompt,*,event,deadline,focus=None):
    import subprocess
    if not isinstance(config,dict) or config.get('enabled') is not True:return {'status':'DISABLED'}
    try:
        reg=bounded(config['registry_path'],65536)
        if reg.get('enabled') is not True:return {'status':'DISABLED'}
        allowed=list(reg.get('acceptance_scope',{}).get('receivers',{})) if 'acceptance_scope' in reg else reg['allowed_receiving_chat_ids']
        scope=membership_scope(reg,session_id)
        if scope['status'] not in ('ACTIVE','LEGACY'):return {'status':scope['status']}
        if 'acceptance_scope' in reg and session_id not in allowed:return {'status':'NOT_ALLOWED'}
        if session_id not in allowed and scope['status']!='ACTIVE':return {'status':'NOT_ALLOWED'}
        from lumen_core.continuity_contract import handoff_helper_ms
        remaining=min(handoff_helper_ms(reg)/1000,deadline-time.monotonic())
        if remaining<=0:raise ValueError('OPTIONAL_DEADLINE')
        request={'registry_path':config['registry_path'],'session_id':session_id,'prompt':prompt[:6000] if isinstance(prompt,str) else None,'event':event,'focus':focus}
        worker=subprocess.run([sys.executable,'-I','-B',str(Path(__file__).resolve()),'--worker'],input=json.dumps(request),text=True,encoding='utf-8',capture_output=True,timeout=remaining,creationflags=getattr(subprocess,'CREATE_NO_WINDOW',0))
        if worker.returncode or len(worker.stdout.encode('utf-8'))>12000:raise ValueError('HELPER_UNAVAILABLE')
        packet=json.loads(worker.stdout)
        if packet.get('status')!='AVAILABLE' or packet.get('chat_id')!=session_id:raise ValueError('PACKET_NOT_AVAILABLE')
        final_scope=membership_scope(reg,session_id,basis=scope.get('basis'))
        if final_scope['status'] not in ('ACTIVE','LEGACY'):return {'status':final_scope['status']}
        render_handoff_packet(packet,'budget-check-delivery-id')
        return {'status':'AVAILABLE','packet':packet}
    except (OSError,ValueError,KeyError,TypeError,AttributeError,RecursionError,subprocess.TimeoutExpired) as error:
        return {'status':'UNAVAILABLE','reason':type(error).__name__}


def worker(request):
    root=Path(__file__).resolve().parents[2]
    # A native -I worker has none of the parent/test process's sibling paths.
    # The selector's shared lexical helper imports the existing tracker utility.
    sys.path[:0]=[str(root),str(root/'tools/continuation-checker')]
    from lumen_core.continuity_contract import validate_registry,receiving_chat_ids
    reg=validate_registry(bounded(request['registry_path'],65536))
    if reg['enabled'] is not True:return {'status':'NOT_READY'}
    scope=membership_scope(reg,request['session_id'])
    if scope['status'] not in ('ACTIVE','LEGACY'):return {'status':scope['status']}
    cache=bounded(Path(reg['runtime_path'])/'cache.json',min(reg['limits'].get('cache_utf8_bytes',524288),524288))
    if cache.get('allowed_chat_ids')!=receiving_chat_ids(reg):raise ValueError('RECEIVER_SCOPE_MISMATCH')
    for key,registered in [('project_id','project_id'),('store_id','workspace_store_id'),('source_host_id','source_host_id'),('projects','projects')]:
        if cache.get(key)!=reg[registered]:raise ValueError('CACHE_IDENTITY_MISMATCH')
    spec=importlib.util.spec_from_file_location('lumen_handoff_selection',root/'tools/continuity-handoffs/select.py')
    module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
    packet=module.select_handoffs(cache,request['session_id'],request.get('prompt'),datetime.now(timezone.utc),authorized_member=scope['status']=='ACTIVE',focus=request.get('focus'))
    if scope.get('basis'):packet['membership_basis']=scope['basis']
    if membership_scope(reg,request['session_id'],basis=scope.get('basis'))['status'] not in ('ACTIVE','LEGACY'):return {'status':'REVOKED_HELD'}
    return add_delivery_coverage(reg,packet)


if __name__=='__main__':
    sys.stdout.reconfigure(encoding='utf-8')
    raw=sys.stdin.read(70000)
    try:
        if len(raw)>=70000:raise ValueError('INPUT_LIMIT')
        print(json.dumps(worker(json.loads(raw)),ensure_ascii=True))
    except (OSError,ValueError,TypeError,KeyError):raise SystemExit(1)

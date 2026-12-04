"""Small owner observations, not a new monitor process or success score."""
import math
import os,sys,hashlib,time
import traceback
from pathlib import Path

_startup=None
def startup_observation(metrics):
    global _startup
    if _startup is not None:return _startup
    if metrics.get('pid')!=os.getpid() or type(metrics.get('created_at')) not in (int,float):return None
    root=Path(__file__).resolve().parents[2];files={};late=False;used=0
    for module in list(sys.modules.values()):
        value=getattr(module,'__file__',None)
        if not value:continue
        path=Path(value).resolve()
        if path.suffix!='.py' or not path.is_relative_to(root) or path.is_relative_to(root/'tests'):continue
        relative=path.relative_to(root).as_posix()
        if not any(relative.startswith(prefix) for prefix in ('lumen_core/','scripts/','tools/conversational-cues/','tools/continuity-handoffs/','tools/continuation-checker/')):continue
        if relative in files:continue
        try:
            stat=path.stat()
            if stat.st_size>1048576 or used+stat.st_size>8*1048576 or len(files)>=200:late=True;continue
            raw=path.read_bytes();used+=len(raw);files[relative]=hashlib.sha256(raw).hexdigest()
            if stat.st_mtime>metrics['created_at'] or (path.stat().st_mtime_ns,path.stat().st_size)!=(stat.st_mtime_ns,stat.st_size):late=True
        except OSError:late=True
    _startup={'schema':'LUMEN-OWNER-STARTUP-1','live_root':str(root),'component':'memory-automation','pid':metrics['pid'],
        'created_at':metrics['created_at'],'observed_at':time.time(),'files':files,'status':'SOURCE_CHANGED_AFTER_START' if late else 'SOURCE_FILES_OBSERVED',
        'qualification':'One observation of imported source files after startup; no proof of exact in-memory bytecode or continued liveness. Late file changes keep adoption unknown.'}
    return _startup

def error_details(error):
    """Bounded exception structure without SQL text, locals or private bodies."""
    result={'type':type(error).__name__,'frames':[{'file':Path(f.filename).name[:180],
        'line':f.lineno,'function':f.name[:80]} for f in traceback.extract_tb(error.__traceback__)[-6:]]}
    code=getattr(error,'sqlite_errorcode',None);name=getattr(error,'sqlite_errorname',None)
    if type(code) is int:result['sqlite_errorcode']=code
    if isinstance(name,str):result['sqlite_errorname']=name[:80]
    return result


def process_metrics():
    import psutil
    try:
        p=psutil.Process();m=p.memory_info()
        return dict(pid=p.pid,created_at=p.create_time(),rss=m.rss,private=getattr(m,'private',None),
                    handles=p.num_handles() if hasattr(p,'num_handles') else None,threads=p.num_threads(),
                    system_available=psutil.virtual_memory().available)
    except psutil.Error:
        return {'status':'UNAVAILABLE'}


def health_snapshot(state,previous,*,now,metrics=None):
    metrics=process_metrics() if metrics is None else metrics
    allowed=('pid','created_at','rss','private','handles','threads','system_available')
    sample={k:v for k in allowed if type(v:=metrics.get(k)) in (int,float) and math.isfinite(v) and v>=0}
    sample['at']=now
    old=previous.get('samples',[])
    if not isinstance(old,list) or len(old)>64:old=[]
    old=[v for v in old if isinstance(v,dict) and v.get('pid')==sample.get('pid') and v.get('created_at')==sample.get('created_at')]
    samples=[*old,sample][-64:]
    first=samples[0]
    owner_status=state.get('status','UNKNOWN');hold=state.get('automatic_review_pause')
    if not isinstance(hold,dict) or not hold:
        reservations=state.get('review_reservations',{})
        hold=next(({'reason':'USAGE_INSPECTION_REQUIRED','reservation_id':rid}
            for rid,r in reservations.items() if isinstance(r,dict) and
            (r.get('pause_automatic') is True or r.get('status')=='RESERVED' and r.get('model_invoked') is True
             and not any(state.get(k) for k in ('inflight','attention_inflight','handoff_inflight')))),None) if isinstance(reservations,dict) else None
    held={k:str(hold.get(k,''))[:100] for k in ('reason','reservation_id')} if hold else None
    status='usage_hold' if held and owner_status in ('ready','daily_limit') else owner_status
    return dict(schema='LUMEN-CUE-HEALTH-1',observed_at=now,status=status,owner_status=owner_status,review_hold=held,startup_observation=startup_observation(metrics),
        review_block=state.get('review_block'),last_review_at=state.get('last_review_at'),
        last_error=state.get('last_error'),reviews=state.get('reviews'),source_retry=state.get('source_retry'),
        last_error_details=state.get('last_error_details') if state.get('last_error') else None,
        index_activity=state.get('index_activity',{}),last_source_index_step=state.get('last_source_index_step'),
        last_publication=state.get('last_verified_publication'),process=sample,samples=samples,
        memory_change={'rss_bytes':sample['rss']-first['rss'] if 'rss' in sample and 'rss' in first else None,
                       'elapsed_seconds':now-first['at'],'diagnosis':'NOT_DETERMINED'},
        qualification='Owner-reported observations. Memory growth alone is not a leak; publication, cue delivery, reading and benefit remain separate.')


def selection_summary(previous,record,identifier,*,now):
    if not isinstance(previous,dict):previous={}
    events=previous.get('events',[])
    if not isinstance(events,list) or len(events)>64:events=[]
    events=[v for v in events if isinstance(v,dict) and isinstance(v.get('id'),str)
            and all(type(v.get(k)) is int and v[k]>=0 for k in ('offered','omitted'))
            and type(v.get('at')) in (int,float) and math.isfinite(v['at'])]
    if previous.get('membership_basis')!=record.get('membership_basis'):events=[]
    if any(e.get('id')==identifier for e in events):return previous
    selected=record.get('selected',[])
    events=[*events,dict(id=identifier,at=now,offered=len(selected),omitted=record.get('omission_count',0))][-64:]
    return dict(schema='LUMEN-SELECTION-SUMMARY-1',chat_id=record['chat_id'],receiver_key=record.get('receiver_key'),membership_basis=record.get('membership_basis'),observed_at=now,events=events,
                sampled_decisions=len(events),offered=sum(v['offered'] for v in events),omissions=sum(v['omitted'] for v in events),
                use_status='NOT_ASSESSED',qualification='Rolling composition sample, not proof of hook delivery, reading, relevance or benefit. Original decision receipts retain reasons and source routes.')

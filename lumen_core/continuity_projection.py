"""Immutable offline projection details; never opened by the foreground hook."""
import copy,hashlib,json,re
from pathlib import Path

def detail_bytes(value):
    return (json.dumps(value,ensure_ascii=False,indent=2,allow_nan=False)+'\n').encode('utf-8')

class CompiledCache(dict):
    """JSON cache plus publisher-only payload, excluded from the foreground JSON."""
    def __init__(self,value,details):
        super().__init__(value);self.details=details

def _path(runtime,sha):
    if not isinstance(sha,str) or not re.fullmatch('[a-f0-9]{64}',sha):raise ValueError('PROJECTION_DETAIL_SHA')
    root=Path(runtime).resolve();folder=root/'projection-details';path=folder/(sha+'.json')
    if folder.is_symlink() or path.is_symlink() or not path.resolve().is_relative_to(root):raise ValueError('PROJECTION_DETAIL_PATH')
    return path

def _hash(handle):
    h=hashlib.sha256()
    for block in iter(lambda:handle.read(65536),b''):h.update(block)
    return h.hexdigest()

def persist_details(runtime,cache):
    from .continuity_store import atomic_json
    ref=cache.get('projection_details_ref')
    if ref is None:return
    if not isinstance(cache,CompiledCache):raise ValueError('PROJECTION_DETAILS_REQUIRED')
    raw=detail_bytes(cache.details);sha=hashlib.sha256(raw).hexdigest()
    if (ref!=dict(kind='LOCAL_PROJECTION_DETAILS',sha256=sha,utf8_bytes=len(raw))
            or cache.details.get('catalog_head')!=cache['catalog_head']):raise ValueError('PROJECTION_DETAILS_MISMATCH')
    path=_path(runtime,sha)
    if not path.exists():atomic_json(path,cache.details)
    with path.open('rb') as handle:
        if _hash(handle)!=sha:raise ValueError('PROJECTION_DETAILS_READBACK')

def read_details(runtime,sha,offset=0,max_bytes=16384):
    if type(offset) is not int or offset<0 or type(max_bytes) is not int or not 2048<=max_bytes<=65536:raise ValueError('PROJECTION_DETAIL_PAGE')
    path=_path(runtime,sha)
    with path.open('rb') as handle:
        before=path.stat()
        if _hash(handle)!=sha:raise ValueError('PROJECTION_DETAILS_INTEGRITY')
        handle.seek(0)
        import io
        with io.TextIOWrapper(handle,encoding='utf-8',newline='') as text:
            remaining=offset
            while remaining:
                skipped=text.read(min(remaining,65536))
                if not skipped:raise ValueError('PROJECTION_DETAIL_OFFSET')
                remaining-=len(skipped)
            block=text.read(max_bytes);low,high=0,len(block)
            while low<high:
                mid=(low+high+1)//2
                if len(json.dumps(block[:mid],ensure_ascii=False).encode('utf-8'))<=max_bytes-1024:low=mid
                else:high=mid-1
            body=block[:low];more=len(block)>low or bool(text.read(1))
        after=path.stat()
        if (before.st_size,before.st_mtime_ns)!=(after.st_size,after.st_mtime_ns):raise ValueError('PROJECTION_DETAILS_CHANGED')
    return dict(schema='LUMEN-PROJECTION-DETAIL-PAGE-1',sha256=sha,offset=offset,text=body,
                next_offset=offset+len(body) if more else None,
                qualification='Exact saved derived projection, not authority, permission or proof of use. Source references retain their original qualifications.')

def bounded_projection(value,subjects,coverage,card_limit,byte_limit):
    details=dict(schema='LUMEN-PROJECTION-DETAILS-1',catalog_head=copy.deepcopy(value['catalog_head']),
                 subjects=subjects,coverage=coverage,qualification=value['qualification'])
    raw=detail_bytes(details)
    value.update(projection='BOUNDED_HEADS_1',projection_details_ref=dict(kind='LOCAL_PROJECTION_DETAILS',
                 sha256=hashlib.sha256(raw).hexdigest(),utf8_bytes=len(raw)),
                 total_active_subject_count=value['active_subject_count'])
    heads=[]
    for subject in subjects:
        if subject['subject_id'] not in {c['subject_id'] for c in value['cards']}:continue
        # This is a literal lexical sample, never a generated summary or evidence.
        text=' '.join(i['statement'] for name in ('claims','open_questions','next_options','action_boundaries') for i in subject[name])
        sample=text.encode('utf-8')[:1024].decode('utf-8',errors='ignore')
        head={k:copy.deepcopy(subject[k]) for k in ('subject_id','subject_key','source_chat_ids','as_of')}
        head.update(related_subjects=subject['related_subjects'][:8],selection_text=sample,
                    lexical_complete=sample==text and len(subject['related_subjects'])<=8)
        head.update({k:[] for k in ('claims','open_questions','next_options','action_boundaries','unresolved_conflicts')})
        heads.append(head)
    value['subjects']=heads[:card_limit]
    counts={}
    for chat,state in coverage['chats'].items():
        counts[chat]={k:copy.deepcopy(state.get(k)) for k in ('source_read_cut','published_cut','delivered_cut')}
        counts[chat].update(pending_turn_ids=state['pending_turn_ids'][:8],pending_detected_turn_ids=[],receipt_gaps=[],
              counts=dict(pending_working=len(state['pending_turn_ids']),pending_detected=len(state['pending_detected_turn_ids']),
                          receipt_gaps=len(state['receipt_gaps']),reported_source_gaps=len(state.get('source_gaps',[]))),
              delivery_status='NOT_OBSERVED',use_status='NOT_ASSESSED')
    value['coverage']=dict(schema=coverage.get('schema','LUMEN-CONTINUITY-COVERAGE-1'),catalog_head=copy.deepcopy(coverage.get('catalog_head',value['catalog_head'])),chats=counts,
                           qualification=coverage.get('qualification',value['qualification']))
    from .continuity_contract import digest
    while True:
        ids={h['subject_id'] for h in value['subjects']}
        value['cards']=[c for c in value['cards'] if c['subject_id'] in ids]
        value.update(active_subject_count=len(ids),omitted_subject_count=value['total_active_subject_count']-len(ids),
                     projection_complete=len(ids)==value['total_active_subject_count'] and all(h['lexical_complete'] for h in value['subjects']),
                     ready_for_selection=bool(ids))
        value['generation']=digest({k:v for k,v in value.items() if k!='generation'})
        if len(detail_bytes(value))<=byte_limit:return CompiledCache(value,details)
        if not value['subjects']:raise ValueError('Required cache envelope exceeds saved-file byte limit; keep previous generation')
        value['subjects'].pop()

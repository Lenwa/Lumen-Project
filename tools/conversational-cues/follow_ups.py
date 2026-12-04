"""Source-bound growth questions using the existing web-review pending list."""
import copy
import hashlib
import json
import time

from context_sources import retained_adapter, source_record


def same_source(left,right):
    if left and left.get('kind')==right.get('kind')=='WORKSPACE_NOTE':
        # Windows and reader transport fields do not change a note revision.
        return all(left['ref'].get(k)==right['ref'].get(k)
            for k in ('store_id','kind','object_id','revision','content_sha256'))
    return left==right


def enqueue_follow_up(manifest,proposal,records,association,index,when,*,view):
    state=copy.deepcopy(manifest.get('web_review',{}))
    try:
        if not isinstance(proposal,dict):raise ValueError('FOLLOW_UP_SHAPE')
        ident=association['id'] if proposal.get('association_id')=='NEW' and association else proposal.get('association_id')
        if ident not in index and (not association or ident!=association['id']):raise ValueError('FOLLOW_UP_ASSOCIATION')
        for key,limit in [('question',600),('reason',800)]:
            if not isinstance(proposal.get(key),str) or not 0<len(proposal[key].strip())<=limit:raise ValueError('FOLLOW_UP_'+key.upper())
        supplied=proposal.get('source')
        if not isinstance(supplied,dict):raise ValueError('FOLLOW_UP_SOURCE')
        if set(supplied)=={'note_ref'}:
            ref=supplied['note_ref']
            if not isinstance(ref,dict) or ref.get('kind')!='NOTE' or not any(r.get('ref')==ref for r in records):raise ValueError('FOLLOW_UP_UNDELIVERED_NOTE')
            source={'kind':'WORKSPACE_NOTE','ref':copy.deepcopy(ref)}
        elif set(supplied)=={'record_ref','source_id'}:
            if not isinstance(supplied['source_id'],str) or not supplied['source_id'].strip():raise ValueError('FOLLOW_UP_SOURCE_ID')
            record=next((r for r in records if r.get('ref')==supplied['record_ref']),None)
            if record is None:raise ValueError('FOLLOW_UP_UNDELIVERED_RECORD')
            parent=record.get('underlying_ref',record['ref'])
            if parent.get('kind')!='archive_event' or parent.get('store_kind')!='CORE':raise ValueError('FOLLOW_UP_NOT_HISTORY')
            routes=[r for r in record.get('source_routes',record.get('source_refs',[])) if r.get('source_id')==supplied['source_id'] and isinstance(r.get('binding'),dict)]
            if len(routes)!=1:raise ValueError('FOLLOW_UP_SOURCE_BINDING')
            source={'kind':'HISTORY_BINDING','record_ref':copy.deepcopy(parent),'route':copy.deepcopy(routes[0]),'view_vector_id':view}
        else:raise ValueError('FOLLOW_UP_SOURCE_SHAPE')
        pending=state.setdefault('pending',[])
        if len(pending)>=8 and not any(p.get('id')==ident for p in pending):
            state['last_follow_up']={'status':'queue_full','id':ident,'question':proposal['question'],'recorded_at':when};return state
        old=next((p for p in pending if p.get('id')==ident),{})
        pending[:]=[p for p in pending if p.get('id')!=ident]
        item={'id':ident,'ref':None if association and ident==association['id'] else copy.deepcopy(index[ident]['ref']),
            'question':proposal['question'].strip(),'motivation':proposal['reason'].strip(),'source':source,
            'source_cursor':{'offset':0},'author':'Reviewer; bounded default-model reviewer','recorded_at':when}
        if old.get('last_step'):item['last_step']=copy.deepcopy(old['last_step'])
        if same_source(old.get('source'),source):
            for field in ('source_cursor','stalled_attempts','not_before_review'):
                if field in old:item[field]=copy.deepcopy(old[field])
        pending.append(item)
        state['last_follow_up']={'status':'queued','id':ident,'question':proposal['question'],'recorded_at':when}
    except (ValueError,KeyError,TypeError) as error:
        state['last_follow_up']={'status':'rejected','reason':str(error)[:200],'recorded_at':when}
    return state


def advance_cursor(cursor,result):
    cursor=copy.deepcopy(cursor or {'offset':0})
    if result.get('status')!='OK':return cursor
    start=result['offset'];end=result['next_offset'];old=cursor.get('offset',0)
    if cursor.get('sha256') and cursor['sha256']!=result['source_sha256']:raise ValueError('SOURCE_CURSOR_DIGEST')
    if start>old:raise ValueError('SOURCE_CURSOR_GAP')
    if end>=old:cursor.update(offset=end,sha256=result['source_sha256'],complete=result['source_complete'])
    return cursor


def read_question_source(source,workspace,research,run_id,view,*,offset=0,max_chars=6000):
    """Exact revision/binding only. Gaps return without substituting another source."""
    if type(offset) is not int or offset<0 or not 1<=max_chars<=16000:raise ValueError('FOLLOW_UP_WINDOW')
    if source['kind']=='WORKSPACE_NOTE':
        ref=source['ref']
        if ref['store_id']!=workspace.store_id:return {'status':'SOURCE_STORE_MISMATCH','records':[]}
        note=workspace.get(ref['object_id'],revision=ref['revision'])
        if note.get('content_sha256')!=ref.get('content_sha256'):return {'status':'SOURCE_DIGEST_MISMATCH','records':[]}
        try:r=source_record(note,workspace.store_id,offset=offset,max_chars=max_chars)
        except ValueError as error:
            if str(error)=='WORKING_SOURCE_IDENTITY_MISMATCH':raise RuntimeError(str(error)) from error
            raise
        return {'status':'OK','records':[r],'offset':offset,'next_offset':r['next_offset'],
            'source_sha256':ref['content_sha256'],'source_complete':r['source_complete']}
    if source['kind']!='HISTORY_BINDING':raise ValueError('FOLLOW_UP_SOURCE_KIND')
    if source['view_vector_id']!=view:return {'status':'SOURCE_VIEW_MISMATCH','records':[]}
    from lumen_core.investigation.history_native import history_connection
    from lumen_core.investigation.adapters.history_native import project_event,bind_record
    from lumen_core.investigation.adapters.sources import resolve_binding
    try:
        research=retained_adapter(research,run_id);retained=research._authorized_snapshot(run_id)
        views,fixed=research._status_views(run_id,retained)
    except ValueError as error:raise RuntimeError('FOLLOW_UP_RETAINED_CUSTODY: '+str(error)) from error
    if views.vector_id!=view or not fixed:raise RuntimeError('HISTORY_VIEW_CHANGED')
    head=next(s['head'] for s in json.loads(views.manifest_bytes)['stores'] if s['store_kind']=='CORE')
    parent=source['record_ref'];deadline=time.monotonic()+20
    with history_connection(views,research.live_source_config,deadline) as db:
        raw=db.execute('SELECT * FROM archive_event WHERE event_id=? AND sequence_no<=?',(parent['object_id'],head['sequence_no'] if head else 0)).fetchone()
        if raw is None:return {'status':'SOURCE_RECORD_OUTSIDE_VIEW','records':[]}
        raw=dict(raw)
        if bytes(raw['exact_bytes']).decode('utf-8')!=raw['payload_json']:raise RuntimeError('HISTORY_EXACT_BYTES_CHANGED')
        row=bind_record(project_event(raw,views)[0],views)
        if any(row['ref'].get(k)!=parent.get(k) for k in ('view_id','store_kind','store_id','kind','object_id','revision','content_sha256')):
            return {'status':'SOURCE_RECORD_IDENTITY_MISMATCH','records':[]}
        routes=[r for r in row.get('source_refs',[]) if r==source['route'] or
            all(r.get(k)==source['route'].get(k) for k in ('target','role','source_id','binding'))]
        if len(routes)!=1:return {'status':'SOURCE_BINDING_CHANGED','records':[]}
        got=resolve_binding(routes[0],db,{})
    if got.get('status')!='OK' or not isinstance(got.get('text'),str):return {'status':got.get('status','SOURCE_ROUTE_UNRESOLVED'),'records':[]}
    text=got['text'];sha=hashlib.sha256(text.encode('utf-8')).hexdigest();expected=routes[0].get('binding',{}).get('source_hash')
    if got.get('sha256')!=sha or expected is not None and expected!='sha256:'+sha:return {'status':'SOURCE_HASH_MISMATCH','records':[]}
    if offset>len(text):return {'status':'SOURCE_OFFSET_CHANGED','records':[]}
    end=min(len(text),offset+max_chars);start_byte=len(text[:offset].encode('utf-8'));count=len(text[offset:end].encode('utf-8'))
    base=dict(row['ref'],kind='operational_journal',object_id='local:source:'+routes[0]['target'],content_sha256=sha,
        span_id=f'utf8:{sha}:{start_byte}:{count}')
    record={'ref':dict(base,store_kind='WORKING_SOURCE',kind='RETAINED_FOLLOW_UP_SOURCE',source_view_vector_id=view),
        'underlying_ref':base,'text':text[offset:end],'source_ref':routes[0]['target'],'span_bytes':[start_byte,start_byte+count],
        'qualification':'Exact registered source window for the saved question; hash checked. Supporting evidence remains attributed, not independent confirmation.'}
    return {'status':'OK','records':[record],'offset':offset,'next_offset':end,'source_sha256':sha,'source_complete':end==len(text)}

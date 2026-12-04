"""Read an exact already-retained History record; never start/resume/refresh."""
import copy
import hashlib
import json
import re
import time

from context_sources import retained_adapter


def read_retained_reference(ref, research, run_id, expected_view, *, offset=0, max_chars=12000):
    if type(offset) is not int or offset < 0 or type(max_chars) is not int or not 1 <= max_chars <= 32000:
        raise ValueError('RETAINED_WINDOW')
    if not isinstance(ref,dict):raise ValueError('RETAINED_REFERENCE')
    passage = ref.get('kind') == 'RETAINED_HISTORY_PASSAGE'
    if not (ref.get('kind') == 'archive_event' and ref.get('store_kind') == 'CORE' or
            passage and ref.get('store_kind') == 'WORKING_SOURCE'):
        return {'records':[], 'gap':'USE_RETAINED_CONTROLLER_ROUTE', 'source_ref':copy.deepcopy(ref),
                'qualification':'This source type still needs its owning controller; no source body acquired.'}
    if passage and ref.get('source_view_vector_id') != expected_view:raise ValueError('RETAINED_VIEW')
    adapter = retained_adapter(research,run_id)
    snapshot = adapter._authorized_snapshot(run_id)
    views,fixed = adapter._status_views(run_id,snapshot)
    if not fixed or views.vector_id != expected_view:raise ValueError('RETAINED_VIEW')
    from lumen_core.investigation.history_native import history_connection
    from lumen_core.investigation.adapters.history_native import project_event,bind_record
    head = next(s['head'] for s in json.loads(views.manifest_bytes)['stores'] if s['store_kind']=='CORE')
    deadline = time.monotonic()+5
    with history_connection(views,adapter.live_source_config,deadline) as db:
        raw = db.execute('SELECT * FROM archive_event WHERE event_id=? AND sequence_no<=? LIMIT 2',
                         (ref.get('object_id'),head['sequence_no'] if head else 0)).fetchall()
        if not raw:return {'records':[],'gap':'RETAINED_RECORD_OUTSIDE_VIEW'}
        if len(raw)!=1:raise ValueError('RETAINED_RECORD_AMBIGUOUS')
        raw=dict(raw[0])
        if bytes(raw['exact_bytes']).decode('utf-8')!=raw['payload_json']:raise ValueError('RETAINED_EXACT_BYTES')
        row=bind_record(project_event(raw,views)[0],views)
    keys=('view_id','store_id','object_id','revision','content_sha256')
    if any(row['ref'].get(k)!=ref.get(k) for k in keys):raise ValueError('RETAINED_IDENTITY_OR_DIGEST')
    text=row['text']
    if passage:
        match=re.fullmatch(r'record-text:([0-9a-f]{64}):(\d+):(\d+)',str(ref.get('span_id','')))
        if not match or hashlib.sha256(text.encode()).hexdigest()!=match[1]:raise ValueError('RETAINED_PASSAGE_DIGEST')
        start,end=int(match[2]),int(match[3])
        if not 0<=start<=end<=len(text):raise ValueError('RETAINED_PASSAGE_EXTENT')
        text=text[start:end]
    elif ref.get('span_id') is not None:
        match=re.fullmatch(r'utf8:([0-9a-f]{64}):(\d+):(\d+)',str(ref['span_id']))
        encoded=text.encode('utf-8')
        if not match or hashlib.sha256(encoded).hexdigest()!=match[1]:raise ValueError('RETAINED_SPAN_DIGEST')
        start,count=int(match[2]),int(match[3])
        if not 0<=start<=start+count<=len(encoded):raise ValueError('RETAINED_SPAN_EXTENT')
        try:text=encoded[start:start+count].decode('utf-8')
        except UnicodeError:raise ValueError('RETAINED_SPAN_UTF8') from None
    if offset>len(text):raise ValueError('RETAINED_OFFSET')
    end=min(len(text),offset+max_chars)
    if time.monotonic()>deadline:raise TimeoutError('Retained evidence read exceeded five seconds')
    record={'ref':copy.deepcopy(ref),'text':text[offset:end],'offset':offset,'next_offset':end,
            'total_characters':len(text),'source_complete':end==len(text),
            'text_sha256':hashlib.sha256(text[offset:end].encode()).hexdigest(),
            'source_routes':row.get('source_refs',[]),
            'qualification':'Exact retained archive-record presentation, not original encounter bytes. Declared original source routes remain separately unread.'}
    return {'records':[record],'references':row.get('relations',[]),'source_complete':end==len(text),
            'next_offset':end,'retained_view':expected_view}


def configured_reader(config):
    """Owner CLI binding, independent of model supplied addresses."""
    from pathlib import Path
    from lumen_core.investigation.contracts import load_config
    from lumen_core.investigation.research_tools import configured_research
    settings=json.loads(Path(config['research_settings']).read_text(encoding='utf-8'))
    source=settings.pop('history_source_config',None)
    research=configured_research(load_config(Path(config['research_config']),history_only=True),settings,
        history_source=load_config(Path(source),history_only=True) if source else None)
    state=json.loads((Path(config['runtime'])/'state.json').read_text(encoding='utf-8'))
    view=state['view_vector_id']
    return lambda ref,**kw:read_retained_reference(ref,research,config['run_id'],view,**kw)


def read_configured_reference(ref,config_loader,**kw):
    if not isinstance(ref,dict):raise ValueError('RETAINED_REFERENCE')
    supported=(ref.get('store_kind')=='CORE' and ref.get('kind')=='archive_event' or
               ref.get('store_kind')=='WORKING_SOURCE' and ref.get('kind')=='RETAINED_HISTORY_PASSAGE')
    if not supported:return read_retained_reference(ref,None,None,None,**kw)
    return configured_reader(config_loader())(ref,**kw)

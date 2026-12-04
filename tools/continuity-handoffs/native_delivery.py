"""Exact native inclusion and separately attributed completed-response assessments."""
import copy,hashlib,json,re,sys
from pathlib import Path
from lumen_core.continuity_contract import canonical,digest,validate_registry
if str(Path(__file__).resolve().parent) not in sys.path:sys.path.insert(0,str(Path(__file__).resolve().parent))
from sources import _identity

_CUES=Path(__file__).resolve().parents[1]/'conversational-cues'
if str(_CUES) not in sys.path:sys.path.insert(0,str(_CUES))
from web_review import completed_window


def _sha(text):return hashlib.sha256(text.encode('utf-8')).hexdigest()


def _outside_sources(text):
    """Skip complete hash-bound source blocks, including marker quotations inside them."""
    result=[];offset=0
    while True:
        match=re.search(r'(?m)^BEGIN LUMEN SOURCE: (.+)\n',text[offset:])
        if not match:result.append(text[offset:]);return ''.join(result)
        begin=offset+match.start();header_end=offset+match.end();result.append(text[offset:begin])
        sha=re.search(r'(?m)^Source bytes SHA256: ([0-9a-f]{64})\n',text[header_end:header_end+3000])
        if not sha:return None
        body_start=header_end+sha.end();marker='\nEND LUMEN SOURCE: '+match.group(1)+'\n';end=body_start
        while True:
            end=text.find(marker,end)
            if end<0:return None
            if _sha(text[body_start:end])==sha.group(1):break
            end+=1
        offset=end+len(marker)


def _registration(registry,chat):
    # Ordinary hub members carry their exact source identity in the committed
    # ticket. Retained identity alone is not current acquisition permission.
    from lumen_core.continuity_membership import delivery_decision,registered_source
    scope=delivery_decision(registry,chat)
    if scope['status'] in ('OPTED_OUT','SUSPENDED','STALE_POLICY','INVALID_TICKET','PUBLICATION_PENDING','REVOKED_HELD'):return None
    if chat in registry['allowed_receiving_chat_ids']:return registry['source_chats'].get(chat)
    if scope['status']=='ACTIVE':return registered_source(registry,chat)
    scope=registry.get('acceptance_scope',{})
    return scope.get('receivers',{}).get(chat)


def _packet_layer(lines, marker, chat):
    """Validate one native layer; retain hashes/identities, never its source bodies."""
    found=[i for i,line in enumerate(lines) if line.startswith(marker+' ')]
    if not found:return {'status':'MISSING'}
    if len(found)!=1:return {'status':'INVALID_PACKET','reason':'DUPLICATE_LAYER'}
    index=found[0];header=lines[index]
    status=re.search(r'\bstatus=([A-Z_]+)',header)
    if status and status.group(1) not in ('AVAILABLE','PARTIAL'):
        reason=re.search(r'\breason=([A-Z_]+)',header)
        return dict(status='HOOK_UNAVAILABLE',hook_status=status.group(1),
                    **({'reason':reason.group(1)} if reason else {}))
    try:
        body=lines[index+1]
        if lines[index+2]!='END '+marker:raise ValueError('LAYER_ENVELOPE')
        packet=json.loads(body)
        if not isinstance(packet,dict) or packet.get('chat_id')!=chat:raise ValueError('RECEIVER')
        limit=16384 if marker=='LUMEN_SOURCES_V1' else 6144
        if len(('\n'+header+'\n'+body+'\nEND '+marker+'\n').encode())>limit:raise ValueError('ENVELOPE_BOUND')
        result={'status':'DELIVERED','packet_sha256':_sha(body),'packet_utf8_bytes':len(body.encode()),
                'packet_status':packet.get('status','AVAILABLE')}
        if marker=='LUMEN_HANDOFFS_V1':
            fields=dict(re.findall(r'(session_id|generation|delivery_id|packet_sha256)=([^ ]+)',header))
            if (fields.get('session_id')!=chat or packet.get('schema')!='LUMEN-CONTINUITY-PACKET-1'
                    or packet.get('status')!='AVAILABLE' or fields.get('generation')!=packet.get('cache_generation')
                    or fields.get('packet_sha256')!=_sha(body) or canonical(packet)!=body
                    or not fields.get('delivery_id')):raise ValueError('PACKET_IDENTITY')
            result.update(delivery_id=fields['delivery_id'],cache_generation=fields['generation'])
        elif marker=='LUMEN_CUES_V1':
            from foreground import expand_cue_snapshot,_exact_note
            value=expand_cue_snapshot(packet)
            decision=packet.get('decision_receipt',{})
            if not isinstance(decision,dict):raise ValueError('CUE_DECISION_SHAPE')
            for cue in value['cues']:
                if not isinstance(cue.get('id'),str) or not 0<len(cue['id'])<=160:raise ValueError('CUE_IDENTITY')
                address=cue.get('address')
                if address is not None or packet.get('selection_origin')=='attention-composition':
                    if (not isinstance(address,dict) or address.get('association_id')!=cue['id']
                            or not _exact_note(address.get('exact_note_ref')) or not _exact_note(address.get('catalog_ref'))
                            or not isinstance(address.get('owning_chat_id'),str) or not address['owning_chat_id']
                            or address.get('store_id')!=address['exact_note_ref']['store_id']
                            or address.get('store_id')!=address['catalog_ref']['store_id']):raise ValueError('CUE_ADDRESS')
            result.update(cue_count=len(value['cues']),cue_ids=[c['id'] for c in value['cues']],
                          selection_status=decision.get('selection_status',packet.get('selection_status','UNSPECIFIED')))
            if not value['cues']:result['status']='DELIVERED_EMPTY'
        else:
            from lumen_core.continuity_contract import _ref
            if (packet.get('schema')!='LUMEN-FOREGROUND-SOURCES-1' or not isinstance(packet.get('records'),list)
                    or len(packet['records'])>4):raise ValueError('SOURCES_SCHEMA')
            for record in packet['records']:
                if (not isinstance(record,dict) or not isinstance(record.get('text'),str)
                        or _sha(record['text'])!=record.get('text_sha256')):raise ValueError('SOURCE_DIGEST')
                _ref(record.get('ref'))
            result['record_count']=len(packet['records'])
        return result
    except (ValueError,KeyError,IndexError,TypeError,AttributeError):
        return {'status':'INVALID_PACKET','reason':'PACKET_VALIDATION'}


def observe_completed_packets(registry,chat_id,turn_id):
    """Inspect native hooks independently of public-message admission/size limits.

    Acquisition errors propagate for bounded retry; immutable missing/failed hooks
    are recorded once and wait for a later real entry. No response/use judgment.
    """
    from sources import acquire_native_window
    from lumen_core.continuity_membership import delivery_decision,require_scope,registered_source
    registry=validate_registry(registry)
    before=delivery_decision(registry,chat_id);require_scope(registry,chat_id,before.get('basis'))
    rows=acquire_native_window(registry,chat_id,turn_id)
    source,path=_identity(registry,chat_id);hooks=[];active=False;complete=False
    for raw in rows:
        row=json.loads(raw);p=row.get('payload',{})
        if row.get('type')=='event_msg' and p.get('type')=='task_started':
            if active or complete or p.get('turn_id')!=turn_id:raise ValueError('NATIVE_TURN_BINDING')
            active=True
        if row.get('type')=='turn_context' and active and p.get('turn_id')!=turn_id:
            raise ValueError('NATIVE_FOREIGN_TURN_CONTEXT')
        if row.get('type')=='event_msg' and p.get('type')=='task_complete':
            if not active or p.get('turn_id')!=turn_id:raise ValueError('NATIVE_COMPLETION_BINDING')
            active=False;complete=True
        if row.get('type')!='response_item' or p.get('type')!='message' or p.get('role')!='developer':continue
        if not active:raise ValueError('NATIVE_HOOK_OUTSIDE_TURN')
        text='\n'.join(c.get('text','') for c in p.get('content',[]) if c.get('type') in ('text','input_text','output_text'))
        header=text.split('\n',1)[0]
        event=re.search(r'\bevent=(UserPromptSubmit|SessionStart)(?:\s|$)',header)
        if not header.startswith('LUMEN_CONTEXT_V1 ') or not event:continue
        outside=_outside_sources(text)
        hooks.append((event.group(1),text,outside,row.get('timestamp')))
    if not complete or active:raise ValueError('NATIVE_COMPLETION_REQUIRED')
    require_scope(registry,chat_id,before.get('basis'))
    if registered_source(registry,chat_id)!=source:raise ValueError('SOURCE_BINDING_CHANGED')
    result=dict(schema='LUMEN-NATIVE-PACKETS-1',chat_id=chat_id,turn_id=turn_id,
                status='NO_NATIVE_HOOK',layers={},membership_basis=before.get('basis'),use_status='NOT_ASSESSED',
                qualification='Completed native inclusion only; no inference of relevance, use, benefit, or earlier-turn coverage.')
    if hooks:
        chosen=[h for h in hooks if h[0]=='UserPromptSubmit'] or hooks
        event,text,outside,stamp=chosen[-1]
        result.update(status='NATIVE_HOOK_OBSERVED',hook_event=event,
                      native_ref=dict(source_path=str(path),session_metadata_sha256=source['session_metadata_sha256'],
                                      message_sha256=_sha(text),turn_id=turn_id,timestamp=stamp))
        for key,marker in [('handoffs','LUMEN_HANDOFFS_V1'),('cues','LUMEN_CUES_V1'),('sources','LUMEN_SOURCES_V1')]:
            result['layers'][key]=_packet_layer(outside.splitlines(),marker,chat_id) if outside is not None else {'status':'INVALID_PACKET','reason':'SOURCE_BLOCK'}
    result['observation_id']=digest(result)
    return result


def observe_delivery(registry,chat_id,turn_id,packet_ref):
    registry=validate_registry(registry)
    return _observe_bound(registry,_registration(registry,chat_id),chat_id,turn_id,packet_ref)


def _observe_bound(registry,source,chat_id,turn_id,packet_ref):
    absent=dict(status='NOT_OBSERVED',chat_id=chat_id,turn_id=turn_id,use_status='NOT_ASSESSED',
                qualification='No matching completed-turn native developer hook packet established.')
    if not source:return dict(absent,status='NOT_ALLOWED')
    try:
        bound=copy.deepcopy(registry);bound['source_chats'][chat_id]=source
        _,path=_identity(bound,chat_id)
        lines=completed_window(path,turn_id);active=None;pending=[];observed=[]
        for raw in lines:
            row=json.loads(raw);payload=row.get('payload',{});typ=row.get('type')
            if not isinstance(payload,dict):return absent
            if typ=='event_msg' and payload.get('type')=='task_started':active=payload.get('turn_id');pending=[]
            elif typ=='turn_context' and active==turn_id and payload.get('turn_id')!=turn_id:return absent
            elif typ=='response_item' and active==turn_id and payload.get('type')=='message' and payload.get('role')=='developer':
                text='\n'.join(c.get('text','') for c in payload.get('content',[]) if c.get('type') in ('text','input_text','output_text'))
                header=text.split('\n',1)[0]
                if not header.startswith('LUMEN_CONTEXT_V1 ') or not re.search(r'event=(UserPromptSubmit|SessionStart)(?:\s|$)',header):continue
                outside=_outside_sources(text)
                if outside is None:continue
                pieces=outside.splitlines()
                for index,line in enumerate(pieces):
                    if not line.startswith('LUMEN_HANDOFFS_V1 session_id=') or index+2>=len(pieces) or pieces[index+2]!='END LUMEN_HANDOFFS_V1':continue
                    fields=dict(re.findall(r'(session_id|generation|delivery_id|packet_sha256)=([^ ]+)',line))
                    body=pieces[index+1];packet=json.loads(body)
                    if len((line+'\n'+body+'\nEND LUMEN_HANDOFFS_V1\n').encode('utf-8'))>6144:continue
                    if (fields.get('session_id')!=chat_id or packet.get('chat_id')!=chat_id
                            or packet.get('schema')!='LUMEN-CONTINUITY-PACKET-1' or packet.get('status')!='AVAILABLE'
                            or fields.get('generation')!=packet.get('cache_generation') or _sha(body)!=fields.get('packet_sha256')
                            or canonical(packet)!=body):continue
                    if any(fields.get(field)!=packet_ref.get(key) for field,key in [('delivery_id','delivery_id'),('generation','cache_generation'),('packet_sha256','packet_sha256')]):continue
                    native=dict(kind='HOOK_DELIVERY',store_kind='CONVERSATION',store_id=chat_id,turn_id=turn_id,
                        object_id=turn_id+'/hook/'+fields['delivery_id'],source_path=str(path),message_sha256=_sha(text),
                        session_metadata_sha256=source['session_metadata_sha256'],cwd=source['cwd'],timestamp=row.get('timestamp'))
                    pending.append(dict(status='NATIVE_CONTEXT_OBSERVED',chat_id=chat_id,turn_id=turn_id,**packet_ref,
                        native_ref=native,packet=packet,use_status='NOT_ASSESSED',
                        qualification='Exact matching packet in a completed native developer hook message. Inclusion is not use or benefit.'))
            elif typ=='event_msg' and payload.get('type')=='task_complete':
                if payload.get('turn_id')==active==turn_id:observed.extend(pending)
                active=None;pending=[]
        if len(observed)!=1:return absent
        receipt=observed[0];receipt['observation_id']=digest(receipt);return receipt
    except (OSError,ValueError,KeyError,TypeError,AttributeError,RecursionError):return absent


def completed_response(receipt,response_ref):
    if (response_ref.get('kind')!='PUBLIC_MESSAGE' or response_ref.get('chat_id')!=receipt['chat_id']
            or response_ref.get('turn_id')!=receipt['turn_id']):raise ValueError('Completed response binding mismatch')
    native=receipt['native_ref'];source={'transcript_path':native['source_path'],'session_metadata_sha256':native['session_metadata_sha256'],'cwd':native['cwd']}
    _identity({'source_chats':{receipt['chat_id']:source},'live_root':native['cwd']},receipt['chat_id'])
    active=None;finals=[];complete=False
    for raw in completed_window(native['source_path'],receipt['turn_id']):
        row=json.loads(raw);p=row.get('payload',{});typ=row.get('type')
        if typ=='event_msg' and p.get('type')=='task_started':active=p.get('turn_id')
        if typ=='response_item' and active==receipt['turn_id'] and p.get('type')=='message' and p.get('role')=='assistant' and p.get('phase')=='final_answer':
            text='\n'.join(c.get('text','') for c in p.get('content',[]) if c.get('type') in ('text','output_text'))
            finals.append((p.get('id'),text))
        if typ=='turn_context' and active==receipt['turn_id'] and p.get('turn_id')!=receipt['turn_id']:raise ValueError('Foreign turn context')
        if typ=='event_msg' and p.get('type')=='task_complete' and p.get('turn_id')==active==receipt['turn_id']:complete=True
    if (not complete or len(finals)!=1 or finals[0][0]!=response_ref.get('message_id')
            or _sha(finals[0][1])!=response_ref.get('message_sha256')):raise ValueError('Exact unambiguous completed final response not found')
    return finals[0][1]


def record_use_assessment(delivery_receipt,response_ref,reviewer,finding,support):
    if delivery_receipt.get('status')!='NATIVE_CONTEXT_OBSERVED':raise ValueError('Native inclusion required before assessing use')
    if digest({k:v for k,v in delivery_receipt.items() if k!='observation_id'})!=delivery_receipt.get('observation_id'):raise ValueError('Observation digest mismatch')
    native=delivery_receipt['native_ref'];chat=delivery_receipt['chat_id']
    source=dict(transcript_path=native['source_path'],session_metadata_sha256=native['session_metadata_sha256'],cwd=native['cwd'])
    binding=dict(live_root=native['cwd'],source_chats={chat:source})
    expected={k:delivery_receipt[k] for k in ('delivery_id','cache_generation','packet_sha256')}
    if _observe_bound(binding,source,chat,delivery_receipt['turn_id'],expected)!=delivery_receipt:raise ValueError('Native observation no longer verifies')
    if not isinstance(reviewer,str) or not reviewer.strip() or finding not in ('USE_OBSERVED','NO_USE_OBSERVED','MISUSED','INCONCLUSIVE','NO_INTRUSION'):
        raise ValueError('Attributed finding required')
    if not isinstance(support,list) or not 1<=len(support)<=8:raise ValueError('Assessment support required')
    text=completed_response(delivery_receipt,response_ref)
    for item in support:
        if (item.get('response_ref')!=response_ref or not isinstance(item.get('quote'),str) or not item['quote']
                or item['quote'] not in text or not isinstance(item.get('assessment'),str) or not item['assessment'].strip()):
            raise ValueError('Exact response quote and attributed assessment required')
    result=dict(schema='LUMEN-CONTINUITY-USE-1',observation_id=delivery_receipt['observation_id'],response_ref=copy.deepcopy(response_ref),
                reviewer=reviewer,use_status=finding,support=copy.deepcopy(support),
                qualification='Reviewer judgment over an exact completed response; not hidden attention telemetry or an isolated causal benefit estimate.')
    result['assessment_id']=digest(result);return result


def persist_record(record,runtime,write_journal):
    """Owned per-receipt consumer ledger; never advances producer source coverage."""
    key='observation_id' if record.get('status')=='NATIVE_CONTEXT_OBSERVED' else 'assessment_id'
    identifier=record.get(key)
    if not isinstance(identifier,str) or not re.fullmatch('[0-9a-f]{64}',identifier):raise ValueError('Positive bound record required')
    if digest({k:v for k,v in record.items() if k!=key})!=identifier:raise ValueError('Record digest mismatch')
    root=Path(runtime)/'consumer';root.mkdir(parents=True,exist_ok=True);path=root/(identifier+'.json')
    def atomic_json(target,value):
        import os,tempfile
        fd,name=tempfile.mkstemp(prefix=target.name+'.',dir=target.parent)
        try:
            with os.fdopen(fd,'w',encoding='utf-8') as stream:stream.write(canonical(value));stream.flush();os.fsync(stream.fileno())
            os.replace(name,target)
        finally:
            if os.path.exists(name):os.unlink(name)
    request=dict(operation='append',operation_id='continuity-consumer-'+identifier,author='Reviewer / continuity observer',
                 title='Continuity '+('native delivery' if key=='observation_id' else 'use assessment'),body=canonical(record))
    if path.exists():
        state=json.loads(path.read_text(encoding='utf-8'))
        if state['record']!=record or state['request']!=request:raise ValueError('Consumer custody mismatch')
    else:state=dict(record=record,request=request);atomic_json(path,state)
    result=write_journal(request);readback=write_journal(dict(operation='get',entry_id=result['entry_id']))
    if readback.get('body')!=request['body']:raise ValueError('Consumer journal readback mismatch')
    state['journal_entry_id']=result['entry_id'];state['readback_verified']=True;atomic_json(path,state)
    return state

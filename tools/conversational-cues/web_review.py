"""Bounded native-delivery evidence and existing-web review policy; no I/O writes."""
import copy
import hashlib
import json
from pathlib import Path
from review_runtime import same_source_ref


def audit_due(state,config,day):
    settings=config.get('web_review',{})
    if not settings.get('enabled'):return False
    total=config.get('reviews_per_day',12);reserved=settings.get('reviews_per_day',0)
    if type(total) is not int or type(reserved) is not int or not 0<reserved<=total:raise ValueError('WEB_REVIEW_ALLOCATION')
    used=state.get('review_attempts',{}).get(day,0)
    checked=state.get('web_audit_attempts',{}).get(day,0)
    wanted=min(reserved,((used+1)*reserved+total-1)//total)
    return checked<wanted


from lumen_core.native_window import completed_window


def read_deliveries(path,chat_id,basis,*,max_bytes=2*1024*1024,max_records=6,max_output_bytes=24000,native_rows=None):
    path=Path(path)
    lines=completed_window(path,basis,window_bytes=max_bytes) if native_rows is None else native_rows
    turn=None;pending=[];completed=[];found=False
    for line in lines:
        try:event=json.loads(line)
        except ValueError:continue
        p=event.get('payload',{});kind=event.get('type')
        if kind=='event_msg' and p.get('type')=='task_started':turn=p.get('turn_id');pending=[]
        if kind=='response_item' and p.get('type')=='message' and p.get('role')=='developer' and turn:
            text='\n'.join(x.get('text','') for x in p.get('content',[]) if x.get('type') in ('text','input_text','output_text'))
            header=text.split('\n',1)[0]
            if not header.startswith('LUMEN_CONTEXT_V1 ') or 'event=UserPromptSubmit' not in header:continue
            # Source-document quotations cannot masquerade as the appended hook layer.
            tail=text[text.rfind('\nEND LUMEN SOURCE:'):] if '\nEND LUMEN SOURCE:' in text else text
            pieces=tail.splitlines()
            for i,part in enumerate(pieces):
                if not part.startswith('LUMEN_CUES_V1 status=AVAILABLE') or i+2>=len(pieces) or pieces[i+2]!='END LUMEN_CUES_V1':continue
                payload=pieces[i+1]
                if len(payload.encode())>6144:continue
                try:value=json.loads(payload)
                except ValueError:continue
                if not isinstance(value,dict) or value.get('schema')!='LUMEN-CUES-1' or value.get('chat_id')!=chat_id:continue
                if not isinstance(value.get('cues'),list) or len(value['cues'])>4:continue
                try:
                    from foreground import expand_cue_snapshot
                    expand_cue_snapshot(value)
                except (ValueError,KeyError,TypeError):continue
                sha=hashlib.sha256(payload.encode()).hexdigest()
                pending.append({'turn_id':turn,'timestamp':event.get('timestamp'),'text':payload,
                    'ref':{'store_kind':'CONVERSATION','store_id':chat_id,'kind':'HOOK_DELIVERY','object_id':str(turn)+'/hook/'+sha[:12],
                           'content_sha256':sha,'source_path':str(path),'timestamp':event.get('timestamp')},
                    'qualification':'Exact cue JSON in a native developer hook message for this completed turn. Delivery, not use or benefit; outside admitted History.'})
        if kind=='event_msg' and p.get('type')=='task_complete':
            if p.get('turn_id')==turn:completed.extend(pending);pending=[];turn=None
            if p.get('turn_id')==basis:found=True;break
    if not found:raise ValueError('COMPLETED_TURN_NOT_IN_DELIVERY_WINDOW')
    kept=[];used=0
    for record in reversed(completed):
        size=len(json.dumps(record,ensure_ascii=False).encode())
        if used+size>max_output_bytes:break
        kept.insert(0,record);used+=size
        if len(kept)>=max_records:break
    return kept


def choose_target(index,manifest,deliveries):
    if not index:raise ValueError('EMPTY_WEB_REVIEW')
    state=manifest.get('web_review',{});pending=state.get('pending',[]);sequence=state.get('reviews',0)
    available=[p for p in pending if p.get('id') in index and p.get('not_before_review',0)<=sequence]
    if available and (sequence%3==0 or len(pending)>=8):
        p=available[0]
        return dict(copy.deepcopy(p),ref=index[p['id']]['ref'],reason='pending-question',deferred_ref=p['ref'])
    if sequence%3!=2:
        delivered=[]
        for record in reversed(deliveries):
            from foreground import expand_cue_snapshot
            try:
                packet=json.loads(record['text'])
                if packet.get('schema')=='LUMEN-CUES-1':packet=expand_cue_snapshot(packet)
                if not isinstance(packet.get('cues'),list):continue
            except (ValueError,KeyError,TypeError,AttributeError):continue
            for cue in packet.get('cues',[]):
                if not isinstance(cue,dict):continue
                ident=cue.get('id');address=cue.get('address',{});refs=cue.get('source_refs',[])
                if address:
                    if address.get('association_id')!=ident or address.get('owning_chat_id')!=manifest.get('chat_id'):continue
                    refs=[address.get('exact_note_ref')]
                if not isinstance(ident,str) or ident not in index or not isinstance(refs,list) or not refs or not isinstance(refs[0],dict):continue
                ref=refs[0];current=index[ident]['ref']
                if address and address.get('store_id')!=current.get('store_id'):continue
                if not all(ref.get(k)==current.get(k) for k in ('kind','store_id','object_id')):continue
                if ident not in [x['id'] for x in delivered]:delivered.append({'id':ident,'ref':current,'reason':'recent-delivery','delivered_ref':ref,'delivery_ref':record['ref']})
        if delivered:
            recent={c['id']:i for i,c in enumerate(state.get('recent_checks',[]))}
            return min(delivered,key=lambda t:recent.get(t['id'],-1))
    ids=sorted(index,key=lambda k:int(k[1:]))
    ident=ids[state.get('older_cursor',0)%len(ids)]
    return {'id':ident,'ref':index[ident]['ref'],'reason':'older-opening'}


def validate_check(final,target,records,*,allowed_endpoints=None,allowed_related=None,allowed_selected=None):
    if not isinstance(final,dict):raise ValueError('WEB_CHECK_OUTPUT_OBJECT')
    check=final.get('web_check')
    if not isinstance(check,dict):raise ValueError('WEB_CHECK_REQUIRED')
    if check.get('id')!=target['id'] or not same_source_ref(check.get('target_ref'),target['ref']):raise ValueError('WEB_CHECK_TARGET')
    disposition=check.get('disposition')
    if disposition not in ('retain','refine','defer'):raise ValueError('WEB_CHECK_DISPOSITION')
    if target.get('source'):
        outcome=check.get('follow_up_outcome')
        if outcome not in ('continue','resolved','dropped'):raise ValueError('FOLLOW_UP_OUTCOME_REQUIRED')
        if disposition=='defer' and outcome!='continue':raise ValueError('FOLLOW_UP_DEFER_OUTCOME')
    reason=check.get('reason')
    if not isinstance(reason,str) or not 0<len(reason.strip())<=800:raise ValueError('WEB_CHECK_REASON')
    association=final.get('association')
    if disposition=='refine':
        if not isinstance(association,dict) or association.get('id')!=target['id']:raise ValueError('WEB_CHECK_REFINEMENT')
        for field,limit in [('title',160),('meaning',1200),('cue',400),('applies_when',300),('quiet_when',300)]:
            if not isinstance(association.get(field),str) or not 0<len(association[field])<=limit:raise ValueError('WEB_CHECK_FIELD')
        for field,allowed in [('endpoints',allowed_endpoints),('related_ids',allowed_related)]:
            values=association.get(field,[])
            if not isinstance(values,list) or len(values)>4 or any(not isinstance(v,str) for v in values) or len(set(values))!=len(values):raise ValueError('WEB_CHECK_LINKS')
            if allowed is not None and any(v not in allowed for v in values):raise ValueError('WEB_CHECK_LINK_IDENTITY')
        submitted=association.get('evidence')
        if not isinstance(submitted,list) or not submitted:raise ValueError('WEB_CHECK_AMENDMENT_SUPPORT')
        for e in submitted:
            if not isinstance(e,dict) or not isinstance(e.get('quote'),str) or not 0<len(e['quote'])<=1000 or not any(same_source_ref(r.get('ref'),e.get('ref')) and e['quote'] in r.get('text','') for r in records):raise ValueError('UNVERIFIED_SOURCE_QUOTE')
    elif association is not None:raise ValueError('WEB_CHECK_UNEXPECTED_ASSOCIATION')
    question=check.get('question','')
    if (disposition=='defer' or check.get('follow_up_outcome')=='continue') and (not isinstance(question,str) or not 0<len(question.strip())<=600):raise ValueError('WEB_CHECK_QUESTION')
    evidence=check.get('evidence',[])
    if not isinstance(evidence,list) or len(evidence)<(0 if disposition=='defer' else 1):raise ValueError('WEB_CHECK_EVIDENCE')
    for e in evidence:
        if not isinstance(e,dict) or not isinstance(e.get('quote'),str) or not 0<len(e['quote'])<=1000:raise ValueError('WEB_CHECK_QUOTE')
        if not any(same_source_ref(r.get('ref'),e.get('ref')) and e['quote'] in r.get('text','') for r in records):raise ValueError('UNVERIFIED_SOURCE_QUOTE')
    selected=final.get('selected_ids',[])
    if not isinstance(selected,list) or len(selected)>4 or any(not isinstance(v,str) for v in selected) or len(set(selected))!=len(selected):raise ValueError('WEB_CHECK_SELECTION')
    if allowed_selected is not None and any(v not in allowed_selected for v in selected):raise ValueError('WEB_CHECK_SELECTION_IDENTITY')
    return {k:copy.deepcopy(check[k]) for k in ('id','target_ref','disposition','reason','question','evidence','follow_up_outcome') if k in check}


def rejected_check(target,error):
    code=str(error)[:160]
    return {'id':target['id'],'target_ref':target['ref'],'disposition':'defer','reason':'Runner rejected this review output: '+code,
            'question':'Complete a source-checked review of this association; the previous output was rejected ('+code+').',
            'evidence':[],'origin':'RUNNER_DEFERRAL','validation_error':code}


def update_review(manifest,target,check,recorded_at):
    old=manifest.get('web_review',{});result=copy.deepcopy(old)
    pending=[p for p in old.get('pending',[]) if p.get('id')!=target['id']]
    if check['disposition']=='defer' or check.get('follow_up_outcome')=='continue':
        old_pending=next((p for p in old.get('pending',[]) if p.get('id')==target['id']),{})
        item={k:copy.deepcopy(target[k]) for k in ('source','source_cursor','motivation','author') if k in target}
        item.update(id=target['id'],ref=target['ref'],question=check['question'],recorded_at=recorded_at)
        expired=False
        if item.get('source') or old_pending and target['reason']=='pending-question':
            stalled=old_pending.get('stalled_attempts',0)+1 if item.get('source_cursor',{})==old_pending.get('source_cursor',{}) else 0
            item.update(stalled_attempts=stalled,not_before_review=old.get('reviews',0)+1+(min(8,2**min(stalled,3)) if stalled else 0))
            expired=stalled>=3
            if expired:
                check=dict(check,follow_up_expired=True,stalled_attempts=stalled,
                    expiry_reason='Three consecutive follow-up attempts without source-reading progress.')
        if item.get('source'):
            item['last_step']={'reason':check['reason'],'evidence':copy.deepcopy(check.get('evidence',[])),
                'source':copy.deepcopy(target['source']),'recorded_at':recorded_at,
                'qualification':'Prior reviewer recap and citations; not newly verified source support in the next review.'}
        if not expired:
            if len(pending)<8:pending.append(item)
            else:check=dict(check,queue_status='full')
    recent=[p for p in old.get('recent_checks',[]) if p.get('id')!=target['id']]
    recent.append({'id':target['id'],'ref':target['ref'],'disposition':check['disposition'],'recorded_at':recorded_at})
    if target.get('source') or check.get('follow_up_expired'):
        check=dict(check,follow_up_context={k:copy.deepcopy(target[k]) for k in ('question','source','source_cursor','motivation') if k in target})
    if check.get('follow_up_expired'):
        result['last_follow_up']={'status':'expired','id':target['id'],'question':target['question'],
            'stalled_attempts':check['stalled_attempts'],'recorded_at':recorded_at}
    result.update(schema='LUMEN-WEB-REVIEW-1',reviews=old.get('reviews',0)+1,pending=pending,recent_checks=recent[-16:],
                  last_check=dict(check,recorded_at=recorded_at,selection_reason=target['reason']),
                  qualification='Bounded review outcomes, not blanket validation, model retention or usefulness scores. Deferred questions remain tentative.')
    if target['reason']=='older-opening':result['older_cursor']=old.get('older_cursor',0)+1
    return result

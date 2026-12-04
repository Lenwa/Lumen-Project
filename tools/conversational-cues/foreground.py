"""Read-only per-prompt availability from the committed web; no model or writes."""
import hashlib
import json
import math
import re
import time
from pathlib import Path
from datetime import datetime,timezone,timedelta
from association_store import AssociationStore,terms,canonical,LookupDeadline
from context_sources import source_record,map_binding_current
from lumen_core.workspace_store import WorkspaceStore

def _exact_note(ref):
    return (isinstance(ref,dict) and set(ref)=={'store_id','kind','object_id','revision','content_sha256'}
            and ref.get('kind')=='NOTE' and all(isinstance(ref.get(k),str) and ref[k] for k in ('store_id','object_id'))
            and type(ref.get('revision')) is int and ref['revision']>0
            and isinstance(ref.get('content_sha256'),str) and re.fullmatch('[0-9a-f]{64}',ref['content_sha256']) is not None)

def inline_recruitment(value):
    """Keep the navigable path; full selection diagnostics stay in the receipt."""
    import copy
    fields=('kind','match_scope','query_preview','query_reason','matched_terms','fields',
            'exact_target','map_note','via','edges','parent','link_qualification')
    result={k:copy.deepcopy(value[k]) for k in fields if k in value}
    if value.get('query_truncated'):result.update(query_truncated=True,query_sha256=value['query_sha256'])
    if value.get('query_reason_truncated'):result['query_reason_truncated']=True
    if value.get('edges_omitted'):result['edges_omitted']=value['edges_omitted']
    for k in ('parent_recruitment','map_path'):
        if k in value:result[k]=inline_recruitment(value[k])
    return result

def compact_cue_snapshot(snapshot,*,for_budget=False):
    """Project transport metadata, preserving every human cue and exact address.

    Full internal snapshots still feed persistence. Only a verified saved
    decision permits replacing its operational metadata with a stable reader
    route; admission may estimate that same shape before persistence happens.
    Address expansion is entirely local and requires no current catalog lookup.
    """
    import copy
    from attention import digest
    value=copy.deepcopy(snapshot);receipt=value.get('decision_receipt',{})
    value.pop('conversation_focus',None) # full internal focus remains in the saved decision/source request
    if value.get('schema')!='LUMEN-CUES-1' or value.get('selection_origin')!='attention-composition':return value
    for cue in value['cues']:
        if cue.get('recruitment'):cue['recruitment']=inline_recruitment(cue['recruitment'])
    persistence=receipt.get('persistence',{})
    if for_budget:
        reference={'decision_id':'0'*64,'receiver_key':receipt['receiver_key'],'reader_route':'tools/conversational-cues/attention.py'}
    elif persistence.get('status')=='SAVED' and persistence.get('readback_verified') is True:
        reference=copy.deepcopy(persistence.get('decision_ref'))
        if not isinstance(reference,dict) or reference.get('reader_route')!='tools/conversational-cues/attention.py' or any(not isinstance(reference.get(k),str) or not re.fullmatch('[0-9a-f]{64}',reference[k]) for k in ('decision_id','receiver_key')):raise ValueError('CUE_DECISION_REFERENCE')
        reference={k:reference[k] for k in ('decision_id','receiver_key','reader_route')}
    else:return value
    sources=[]
    for cue in value['cues']:
        address=cue.get('address',{})
        if (not isinstance(address,dict) or set(address)!={'store_id','owning_chat_id','association_id','exact_note_ref','catalog_ref'}
                or address.get('association_id')!=cue.get('id') or not _exact_note(address.get('exact_note_ref')) or not _exact_note(address.get('catalog_ref'))
                or address['exact_note_ref']['store_id']!=address.get('store_id') or address['catalog_ref']['store_id']!=address.get('store_id')):continue
        source={k:copy.deepcopy(address[k]) for k in ('store_id','owning_chat_id','catalog_ref')}
        if source not in sources:sources.append(source)
        note=address['exact_note_ref']
        cue['address_route']={'source':sources.index(source),'note':[note['object_id'],note['revision'],note['content_sha256']],'sha256':digest(address)}
        del cue['address']
    if sources:value['cue_routes']={'schema':'LUMEN-CUE-ROUTES-1','sources':sources}
    # Contextual reasons and read bases remain inline. These fields concern
    # selection diagnostics only; the exact full omission/discovery record is
    # independently bound by its decision digest and supported reader.
    keep=('plan_sha256','selection_status','subject_basis','omission_count','scoped_suppression_count','reviewed_context_omitted','discovery_status')
    value['decision_receipt']={k:receipt[k] for k in keep if k in receipt}
    value['decision_receipt']['details_ref']=reference
    value['decision_receipt']['qualification']='Selection metadata only; full omission/discovery details at details_ref.'
    return value

def expand_cue_snapshot(snapshot):
    """Validate and restore self-contained exact identities from a v1 route table."""
    import copy
    from attention import digest
    value=copy.deepcopy(snapshot)
    if not isinstance(value,dict) or value.get('schema')!='LUMEN-CUES-1':raise ValueError('CUE_SNAPSHOT_SCHEMA')
    if not isinstance(value.get('cues'),list) or len(value['cues'])>4 or any(not isinstance(c,dict) for c in value['cues']):raise ValueError('CUE_ROUTE_CUES')
    routes=value.get('cue_routes')
    if routes is None:
        if any('address_route' in c for c in value.get('cues',[])):raise ValueError('CUE_ROUTE_MISSING')
        return value
    if not isinstance(routes,dict) or set(routes)!={'schema','sources'} or routes.get('schema')!='LUMEN-CUE-ROUTES-1':raise ValueError('CUE_ROUTE_SCHEMA')
    sources=routes['sources']
    if not isinstance(sources,list) or not 1<=len(sources)<=4:raise ValueError('CUE_ROUTE_SOURCES')
    for source in sources:
        if (not isinstance(source,dict) or set(source)!={'store_id','owning_chat_id','catalog_ref'} or not _exact_note(source.get('catalog_ref'))
                or any(not isinstance(source.get(k),str) or not source[k] for k in ('store_id','owning_chat_id'))
                or source['catalog_ref']['store_id']!=source['store_id']):raise ValueError('CUE_ROUTE_SOURCE')
    if not isinstance(value.get('cues'),list) or len(value['cues'])>4:raise ValueError('CUE_ROUTE_CUES')
    for cue in value['cues']:
        if not isinstance(cue,dict):raise ValueError('CUE_ROUTE_CUE')
        route=cue.get('address_route')
        if route is None:continue
        if not isinstance(route,dict) or set(route)!={'source','note','sha256'} or 'address' in cue:raise ValueError('CUE_ROUTE_SHAPE')
        slot=route['source'];note=route['note']
        if type(slot) is not int or not 0<=slot<len(sources) or not isinstance(note,list) or len(note)!=3:raise ValueError('CUE_ROUTE_INDEX')
        source=sources[slot]
        ref={'store_id':source['store_id'],'kind':'NOTE','object_id':note[0],'revision':note[1],'content_sha256':note[2]}
        if not _exact_note(ref) or not isinstance(cue.get('id'),str) or not cue['id']:raise ValueError('CUE_ROUTE_NOTE')
        address={k:copy.deepcopy(source[k]) for k in ('store_id','owning_chat_id','catalog_ref')}
        address.update(association_id=cue['id'],exact_note_ref=ref)
        if digest(address)!=route['sha256']:raise ValueError('CUE_ROUTE_IDENTITY')
        cue['address']=address;del cue['address_route']
    del value['cue_routes']
    return value

def discovery_metadata(found,sources):
    import copy
    gaps=[]
    for gap in found.get('gaps',[])[:2]:
        item=copy.deepcopy(gap);address=item.get('address',{})
        if not item.get('source_id') and address:
            item['source_id']=next((s['source_id'] for s in sources if s['store_id']==address.get('store_id') and s['owning_chat_id']==address.get('owning_chat_id') and s['manifest_note_id']==address.get('catalog_ref',{}).get('object_id')),None)
        gaps.append(item)
    return {'discovery_gaps':gaps,'discovery_gaps_not_inline':max(0,len(found.get('gaps',[]))-len(gaps)),
            'discovery_omitted_count':found.get('omitted_count',0),'discovery_continuation':copy.deepcopy(found.get('continuation'))}


def reviewed_possibility_allowed(prompt,state):
    """Reconsider an earlier judgment without claiming a new scope match."""
    from conversation_scope import needs_completed_context,scope_redirection
    from contextual_query import focus_correction
    return (not state.get('focus_correction') and not focus_correction(prompt)
            and not withdrawn_scope(prompt) and not scope_redirection(prompt)
            and needs_completed_context(prompt))


def reviewed_context(plan,origin,feedback,validity):
    from attention import address_key,digest
    from contextual_query import _utf8_prefix
    subjects=set(plan.get('subject_keys',[]));constraints=[]
    for c in plan.get('candidates',[]):
        if c['decision']=='quiet' and validity.get(address_key(c['address']))=='VALID':
            constraints.append({'id':c['address']['association_id'],'address_key':address_key(c['address']),
                'subject_keys':list(plan['subject_keys']),'kind':'REVIEWED_QUIET','reason':c['reason']})
    for item in feedback:
        if item.get('decision')=='suppress' and subjects.intersection(item.get('subject_keys',[])):
            constraints.append({'id':item['address']['association_id'],'address_key':address_key(item['address']),
                'subject_keys':item['subject_keys'],'kind':'SCOPED_SUPPRESSION','reason':item.get('reason',''),
                'outcome_id':item.get('outcome_id'),'review_id':item.get('review_id'),'created_at':item.get('created_at'),
                'judgment_author':item.get('judgment_author','NOT_SPECIFIED'),'user_rejection_observed':item.get('user_rejection_observed','NOT_ESTABLISHED')})
    return {'as_of':plan['created_at'],'expires_at':plan['expires_at'],'plan_sha256':digest(plan),
            'activity_description':plan.get('activity_description',''),
            'subject_keys':list(plan.get('subject_keys',[])),
            'current_applicability':'UNKNOWN' if origin=='REVIEWED_POSSIBILITY' else 'SCOPE_HINT',
            'scoped_constraints':constraints,'constraint_count':len(constraints),
            'qualification':'Earlier reviewer interpretation. Reconsider against the current request. Constraints apply in their stated context; no global suppression or fresh semantic judgment. Review time is distinct from host liveness.'}


def inline_reviewed_context(full):
    import copy
    from contextual_query import _utf8_prefix
    value=copy.deepcopy(full)
    text=value['activity_description'];value['activity_description']=_utf8_prefix(text,512)
    value['activity_truncated']=value['activity_description']!=text
    value['scoped_constraints']=value['scoped_constraints'][:4]
    value['constraints_not_inline']=len(full['scoped_constraints'])-len(value['scoped_constraints'])
    for item in value['scoped_constraints']:
        item['reason_excerpt']=_utf8_prefix(item.pop('reason'),120)
    return value


def review_time_current(plan,now):
    try:
        created=datetime.fromisoformat(plan['created_at']);expires=datetime.fromisoformat(plan['expires_at'])
        return created.tzinfo is not None and expires.tzinfo is not None and created<=now<expires
    except (KeyError,ValueError,TypeError):return False


def fit_reviewed_context(snapshot,maximum):
    """Optional context cannot jam admission or replace whole authored reasons."""
    context=snapshot.get('reviewed_context')
    if not context:return
    def fits():return len(canonical(compact_cue_snapshot(snapshot,for_budget=True)).encode())<=maximum
    if fits():return
    if 'activity_description' in context:
        context.pop('activity_description');context['activity_omitted']='BYTE_LIMIT'
    if fits():return
    if context.get('scoped_constraints'):
        context['scoped_constraints']=[];context['constraints_not_inline']=context['constraint_count']
        context['constraints_omitted']='BYTE_LIMIT; see decision details'
    if fits():return
    snapshot.pop('reviewed_context')
    snapshot['decision_receipt']['reviewed_context_omitted']='BYTE_LIMIT; see decision details'

def compose_cues(receiver,prompt,state,reviewed,recruited,feedback,limits,now,*,decision_details=None):
    """Pure bounded composition. Structural scope checks aren't prose interpretation."""
    import copy
    from attention import digest,address_key
    if now.tzinfo is None:raise ValueError('COMPOSITION_TIME')
    maximum=limits.get('max_bytes',5400);count=limits.get('max_cues',4);discovery_limit=limits.get('discovery_limit',0)
    if type(maximum) is not int or not 1024<=maximum<=5400 or type(count) is not int or not 0<=count<=4:raise ValueError('COMPOSITION_LIMIT')
    if type(discovery_limit) is not int or not 0<=discovery_limit<=4:raise ValueError('DISCOVERY_LIMIT')
    receipt={'receiver_key':digest([receiver['host_id'],receiver['chat_id'],str(Path(receiver['root']).resolve())]),'prompt_sha256':hashlib.sha256((prompt or '').encode()).hexdigest(),'handoff_generation':state.get('cache_generation'),'catalog_head':state.get('catalog_head'),'plan_sha256':digest(reviewed) if reviewed else None,'selected':[],'omitted':[],'qualification':'Emission/structural applicability only; no native inclusion, semantic prose check, use or reward.'}
    if state.get('subject_basis'):receipt['subject_basis']=state['subject_basis']
    if state.get('scope_source_refs'):receipt['scope_source_refs']=state['scope_source_refs']
    receipt.update(state.get('discovery_metadata',{}))
    if state.get('route_metadata'):receipt['catalogs']=state['route_metadata']['catalogs']
    snapshot={'schema':'LUMEN-CUES-1','chat_id':receiver['chat_id'],'generation':0,'selection_origin':'attention-composition','selection_basis':'CURRENT_PROMPT_AND_REVIEWED_STATE','created_at':now.isoformat(),'expires_at':(now+timedelta(minutes=10)).isoformat(),'basis_turn':'prompt:'+receipt['prompt_sha256'][:16],'cues':[],'decision_receipt':receipt,'qualification':'Tentative branches. Reviewed reasons retain their old source basis; current recruitment alone has UNKNOWN_RELEVANCE. No permission or source-support upgrade.'}
    snapshot.update({k:v for k,v in state.get('route_metadata',{}).items() if k!='catalogs'})
    queued=[];blocked=set();seen=set();current_subjects=set(state.get('subject_keys',[]));basis=state.get('basis',{})
    all_omissions=[]
    def omit(candidate,reason):
        a=candidate['address'];item={'id':a['association_id'],'address_key':address_key(a),'reason':reason}
        all_omissions.append(item)
        # Omission details cannot consume the capacity whose admission they
        # describe. Full metadata travels separately to the existing hook log.
        if len(receipt['omitted'])<2:receipt['omitted'].append(item)
    full_review_context=None
    if reviewed:
        review_origin='REVIEWED'
        reason='FOCUS_CORRECTION_PENDING' if state.get('focus_correction') else None
        expected=digest([receiver['host_id'],receiver['chat_id'],str(Path(receiver['root']).resolve())])
        if reviewed.get('schema')!='LUMEN-ATTENTION-PLAN-1' or reviewed.get('receiver_key')!=expected:reason='RECEIVER_SCOPE'
        elif not review_time_current(reviewed,now):reason='EXPIRED_PLAN'
        elif basis.get('plan_sha256')!=digest(reviewed) or basis.get('catalog_head')!=state.get('catalog_head'):reason='DEPENDENCY_UNCHECKED_OR_CHANGED'
        elif current_subjects and not current_subjects.intersection(reviewed.get('subject_keys',[])):reason='SUBJECT_SWITCH'
        elif not current_subjects and not state.get('continuation'):reason='UNKNOWN_RELEVANCE'
        if reason=='UNKNOWN_RELEVANCE' and reviewed_possibility_allowed(prompt,state):
            reason=None;review_origin='REVIEWED_POSSIBILITY'
        if reason is None and any(basis.get('candidate_validity',{}).get(address_key(c['address']))=='VALID' for c in reviewed.get('candidates',[])):
            full_review_context=reviewed_context(reviewed,review_origin,feedback,basis.get('candidate_validity',{}))
            snapshot['reviewed_context']=inline_reviewed_context(full_review_context)
        for candidate in sorted(reviewed.get('candidates',[]),key=lambda c:c['rank']):
            key=address_key(candidate['address']);why=reason or basis.get('candidate_validity',{}).get(key,'DEPENDENCY_UNCHECKED')
            if why!='VALID':omit(candidate,why);continue
            if candidate.get('decision') not in ('open','quiet'):omit(candidate,'INVALID_REVIEW_DECISION');continue
            if candidate['decision']=='quiet':
                if review_origin=='REVIEWED':blocked.add(key)
                omit(candidate,'REVIEWED_QUIET');continue
            queued.append((candidate,review_origin))
    feedback_subjects=current_subjects or (set(reviewed.get('subject_keys',[])) if reviewed and state.get('continuation') else set())
    active_feedback=[item for item in feedback if item.get('decision')=='suppress' and feedback_subjects.intersection(item.get('subject_keys',[]))]
    for item in active_feedback:blocked.add(address_key(item['address']))
    if active_feedback:
        receipt['scoped_suppressions']=[{'id':item['address']['association_id'],'address_key':address_key(item['address']),'reason':'CONTEXT_SUPPRESSED'} for item in active_feedback][:4]
        receipt['scoped_suppression_count']=len(active_feedback)
        receipt['suppression_qualification']='Scoped availability restrictions; an entry does not establish that the candidate was recruited or used.'
    fit_reviewed_context(snapshot,maximum-200)
    current=recruited.get('candidates',[]);review_queue=queued
    direct=[(c,c.get('origin','CURRENT_PROMPT')) for c in current if c.get('origin')!='RELATED_BRANCH'];quiet=[(c,'RELATED_BRANCH') for c in current if c.get('origin')=='RELATED_BRANCH']
    from collections import deque
    queued=deque(review_queue);tail=direct[:1]+quiet[:1]+direct[1:]+quiet[1:];reserved=False
    related=0;discoveries=0;reviewed_byte_omitted=False
    while queued or tail:
        if not queued:queued.extend(tail);tail=[]
        candidate,origin=queued.popleft()
        address=candidate['address'];key=address_key(address)
        if key in seen:omit(candidate,'DUPLICATE');continue
        seen.add(key)
        if key in blocked:omit(candidate,'CONTEXT_SUPPRESSED');continue
        is_reviewed=origin in ('REVIEWED','REVIEWED_POSSIBILITY')
        discovery=bool(limits.get('reviewed_only') and not is_reviewed)
        if state.get('focus_correction'):omit(candidate,'FOCUS_CORRECTION_PENDING');continue
        if discovery and not discovery_limit:omit(candidate,'AWAITING_CONTEXT_REVIEW');continue
        if discovery and withdrawn_scope(prompt):omit(candidate,'EXPLICIT_SCOPE_WITHDRAWAL');continue
        if not is_reviewed and reviewed_byte_omitted:omit(candidate,'REVIEWED_PRIORITY_BYTE_LIMIT');continue
        if discovery and discoveries>=discovery_limit:omit(candidate,'DISCOVERY_COUNT_LIMIT');continue
        if origin=='RELATED_BRANCH' and related>=1:omit(candidate,'QUIETER_BRANCH_LIMIT');continue
        if len(snapshot['cues'])>=count:omit(candidate,'COUNT_LIMIT');continue
        cue={k:copy.deepcopy(candidate[k]) for k in ('title','cue','applies_when','quiet_when')}
        cue.update(id=address['association_id'],address=copy.deepcopy(address),selection_origin=origin)
        if candidate.get('qualification'):cue['qualification']=candidate['qualification']
        if is_reviewed:cue.update(contextual_reason=candidate['reason'],read_basis=candidate['read_basis'])
        elif candidate.get('recruitment'):cue['recruitment']=copy.deepcopy(candidate['recruitment'])
        if origin=='REVIEWED_POSSIBILITY':cue['relevance_status']='UNKNOWN'
        if discovery:cue.update(selection_origin='DISCOVERY',recruitment_origin=origin,relevance_status='UNREVIEWED')
        proposal=copy.deepcopy(snapshot);proposal['cues'].append(cue)
        fit_reviewed_context(proposal,maximum-200)
        # Admission measures the eventual qualified projection. Meanings are
        # never replaced by a source pointer merely to fit another candidate.
        if len(canonical(compact_cue_snapshot(proposal,for_budget=True)).encode())>maximum-200:
            omit(candidate,'BYTE_LIMIT')
            # Keep whole reviewed reasons and exact routes. A smaller,
            # unreviewed branch cannot take their remaining byte allowance.
            if origin=='REVIEWED':reviewed_byte_omitted=True
            continue
        # Keep the same receipt object for subsequent selection bookkeeping.
        if 'reviewed_context' in proposal:snapshot['reviewed_context']=proposal['reviewed_context']
        elif 'reviewed_context' in snapshot:snapshot.pop('reviewed_context')
        if proposal['decision_receipt'].get('reviewed_context_omitted'):receipt['reviewed_context_omitted']=proposal['decision_receipt']['reviewed_context_omitted']
        snapshot['cues'].append(cue);receipt['selected'].append({'id':cue['id'],'address_key':key,'origin':cue['selection_origin']})
        if is_reviewed and not reserved:
            if origin=='REVIEWED_POSSIBILITY':
                queued=deque(tail+list(queued));tail=[]
            elif not (limits.get('reviewed_only') and discovery_limit):
                queued=deque(direct[:1]+quiet[:1]+list(queued)+direct[1:]+quiet[1:]);tail=[]
            reserved=True
        if origin=='RELATED_BRANCH':related+=1
        if discovery:discoveries+=1
    receipt['selection_status']='AVAILABLE' if snapshot['cues'] else 'PENDING_CONTEXT_REVIEW' if state.get('focus_correction') or any(r['reason'] in ('AWAITING_CONTEXT_REVIEW','UNKNOWN_RELEVANCE','SUBJECT_SWITCH') for r in all_omissions) else 'NO_APPLICABLE_CUE'
    receipt['omission_count']=len(all_omissions);receipt['omission_details_not_inline']=len(all_omissions)-len(receipt['omitted'])
    if decision_details is not None:
        decision_details.update(omitted=all_omissions,omission_count=len(all_omissions),omission_details_not_inline=0)
        if full_review_context:decision_details['reviewed_context']=full_review_context
    if len(canonical(compact_cue_snapshot(snapshot,for_budget=True)).encode())>maximum:raise ValueError('COMPOSITION_METADATA_OVER_BUDGET')
    if len(canonical(snapshot).encode())>24576:raise ValueError('COMPOSITION_INTERNAL_OVER_BUDGET')
    return snapshot


def attach_source_previews(snapshot,reader,*,max_bytes=5400):
    """Reopen existing linked sources only after cue admission; never drop a cue.

    Preview text is exact source exposure, not a new relevance/support judgment.
    Original kinds needing the retained controller remain visible source gaps.
    """
    import copy
    from lumen_core.workspace_retrieval import select_passages
    for cue in snapshot['cues']:
        address=cue['address'];preview=None
        try:
            opened=reader.follow(address,address['exact_note_ref'],max_chars=32000)
            record=opened['records'][0]
            if not record['source_complete']:raise ValueError('ASSOCIATION_PREVIEW_SOURCE_INCOMPLETE')
            association=json.loads(record['text'])['association']
            amendments=association.get('last_refinement',{}).get('evidence',[])
            evidence=amendments or association.get('evidence',[])
            if not evidence:
                preview={'status':'NO_SUPPORT_ROUTE'}
            else:
                item=evidence[0];source_ref=copy.deepcopy(item['ref'])
                followed=reader.follow(address,source_ref,max_chars=32000)
                if not followed.get('records'):
                    preview={'status':followed.get('gap','SOURCE_UNAVAILABLE'),'ref':source_ref}
                else:
                    source=followed['records'][0];text=source['text'];raw=text.encode('utf-8')
                    passages=select_passages(text,item.get('quote','') or cue['title'],max_bytes=768,limit=1)
                    if passages:
                        passage=passages[0];start=len(raw[:passage['byte_offset']].decode('utf-8'));excerpt=passage['text']
                    else:
                        start=0;excerpt=raw[:768].decode('utf-8',errors='ignore')
                    end=start+len(excerpt);ref=copy.deepcopy(source['ref']);ref['span_id']=f'characters:{start}:{end}'
                    preview={'status':'AVAILABLE','ref':ref,'text':excerpt,'source_complete':bool(source['source_complete'] and start==0 and end==len(text)),
                             'next_offset':end,'total_characters':source['total_characters'],
                             'basis':'AMENDMENT_EVIDENCE' if amendments else 'ORIGINAL_EVIDENCE',
                             'qualification':'Exact source excerpt; attributed reports/interpretations retain their limits. Partial exposure is not complete source review.'}
        except (OSError,ValueError,KeyError,TypeError,IndexError):
            preview={'status':'SOURCE_UNAVAILABLE'}
        proposed=copy.deepcopy(snapshot);proposed['cues'][snapshot['cues'].index(cue)]['source_preview']=preview
        # Leave room for the remaining cues' unavailable/budget markers too.
        if len(canonical(compact_cue_snapshot(proposed,for_budget=True)).encode())<=max_bytes-200:
            cue['source_preview']=preview
        else:
            proposed=copy.deepcopy(snapshot);proposed['cues'][snapshot['cues'].index(cue)]['source_preview_status']='BYTE_LIMIT'
            if len(canonical(compact_cue_snapshot(proposed,for_budget=True)).encode())<=max_bytes:
                cue['source_preview_status']='BYTE_LIMIT'
    return snapshot

VAGUE={'ok','okay','yes','no','please','thank','thanks','go','ahead','do','it','that','this','let','let’s','lets','try','continue','good','great','sounds','fine','sure','girl','reviewer','operator','look','tell','me','what','think','want','can','could','would','you','your','we','us','our','now','next','again','right','alright','all','just','really'}
VAGUE.update({'make','some','something','thing','stuff','get','back','start','help','talk','about','s'})
VAGUE={t for word in VAGUE for t in terms(word)}

def subject_words(text):
    from conversation_scope import active_request,distinctive_words
    return ' '.join(distinctive_words(active_request(text)))

def recent_subject(path):
    """Only a bounded last completed public exchange, never unfinished output."""
    with Path(path).open('rb') as f:
        size=f.seek(0,2);f.seek(max(0,size-65536));raw=f.read(65536)
    lines=raw.splitlines();lines=lines[1:] if size>65536 else lines
    current=[];completed=[];turn=None
    for line in lines:
        try:event=json.loads(line)
        except ValueError:continue
        p=event.get('payload',{})
        if event.get('type')=='event_msg' and p.get('type')=='task_started':turn=p.get('turn_id');current=[]
        if event.get('type')=='response_item' and p.get('type')=='message' and (p.get('role')=='user' or p.get('role')=='assistant' and p.get('phase')=='final_answer'):
            value='\n'.join(x.get('text','') for x in p.get('content',[]) if x.get('type') in ('input_text','output_text','text'))
            if value and not value.lstrip().startswith('<environment_context>'):current.append(value[:1600])
        if event.get('type')=='event_msg' and p.get('type')=='task_complete' and turn and p.get('turn_id')==turn:completed=list(current)
    return ' '.join(completed[-2:])[:3200]

def select_snapshot(config,chat_id,prompt,*,now=None,decision_details=None,discovery_deadline=None,on_stage=None,focus=None):
    if discovery_deadline is not None and (type(discovery_deadline) not in (int,float) or not math.isfinite(discovery_deadline)):raise ValueError('DISCOVERY_DEADLINE')
    if config.get('composition',{}).get('enabled'):return select_shared_snapshot(config,chat_id,prompt,now=now,decision_details=decision_details,discovery_deadline=discovery_deadline,on_stage=on_stage,focus=focus)
    if not chat_id or chat_id!=config['chat_id']:raise ValueError('CHAT_SCOPE')
    def forbidden(*a,**k):raise ValueError('INDEX_REBUILD_REQUIRED')
    ws=WorkspaceStore(config['workspace_path'])
    if ws.store_id!=config['workspace_store_id']:raise ValueError('WORKSPACE_SCOPE')
    note=ws.get(config['manifest_note_id']);source_record(note,ws.store_id,max_chars=32000)
    manifest=json.loads(note['body'])
    if manifest.get('schema')!='LUMEN-CUE-WEB-2' or manifest.get('chat_id')!=chat_id:raise ValueError('MANIFEST_SCOPE')
    path=Path(config['index_path'])
    if path.exists() and path.stat().st_size>8*1024*1024:raise ValueError('INDEX_SIZE_LIMIT')
    # Missing/corrupt caches are rebuilt by their owner, never inside a hook.
    store=AssociationStore(ws,forbidden,forbidden,chat_id,path)
    query=prompt[:6000] if isinstance(prompt,str) else ''
    basis='CURRENT_PROMPT'
    query=subject_words(query)
    if not query:
        query=recent_subject(config['transcript']) if config.get('transcript') else ''
        query=subject_words(query)
        basis='LAST_COMPLETED_EXCHANGE'
    projection={'source':{}}
    if config.get('source_map_note_id'):
        mapping=ws.get(config['source_map_note_id']);projection['source']=source_record(mapping,ws.store_id,max_chars=32000)['ref']
    result=store.neighborhood(manifest,[{'reason':'conversation','query':query}],limit=12,max_bytes=24000,explore=False)
    # One existing related branch may supply the quieter, older opening. This
    # follows authored links only; it creates no relationship or strength update.
    known={a['id'] for a in result['associations']};index=store.index(manifest)
    related=next((ident for a in result['associations'][:2] if map_binding_current(a,projection)
                  for ident in a.get('related_ids',[]) if ident in index and ident not in known),None)
    if related and len(result['associations'])<4:
        branch=store.neighborhood(manifest,[{'reason':'existing-related-branch','query':related}],limit=1,max_bytes=12000,explore=False)
        result['associations'].extend(branch['associations'])
    now=now or datetime.now(timezone.utc)
    snapshot={'schema':'LUMEN-CUES-1','chat_id':chat_id,'generation':0,'selection_origin':'prompt-reselection','selection_basis':basis,
              'created_at':now.isoformat(),'expires_at':(now+timedelta(minutes=10)).isoformat(),
              'basis_turn':'prompt:'+hashlib.sha256(query.encode()).hexdigest()[:16],'note_id':note['note_id'],'revision':note['revision_no'],'cues':[],
              'qualification':'Normalized-term availability from saved interpretations; source support and usefulness are not newly established. No review quota, semantic write or inference.'}
    for a in result['associations']:
        if not map_binding_current(a,projection):continue
        cue={k:a[k] for k in ('id','title','cue','applies_when','quiet_when')}
        cue['source_refs']=[a['association_ref']]
        if a.get('source_qualification'):cue['qualification']=a['source_qualification']
        proposal=dict(snapshot,cues=[*snapshot['cues'],cue])
        if len(canonical(proposal).encode())<=5400:snapshot=proposal
        if len(snapshot['cues'])==4:break
    # A concurrent publication may replace the cache; each returned route still
    # names the exact committed revision that was read, not an unverified latest.
    return snapshot

def withdrawn_scope(prompt):
    from conversation_scope import without_purpose_clauses
    prompt=without_purpose_clauses(prompt)
    return bool(re.search(r"\b(?:ignore|stop|cancel|forget|avoid)\b|\bno\s+more\b|\b(?:do\s+not|don['’]t)\s+(?:return|follow|bring|use|show|discuss|include|resume|play)\b",prompt,re.I))

def reviewed_context_scope(plan,chat_id,prompt,now,*,previous=None):
    """A bounded source anchor for a judgment, never a new semantic judgment.

    Ordinary rewording need not repeat a handoff label. Explicit redirection
    and new topics cannot borrow a prior review just because it exists.
    """
    from conversation_scope import active_request,needs_completed_context,distinctive_words,scope_terms,scope_redirection
    if not plan or plan.get('basis',{}).get('receiver',{}).get('chat_id')!=chat_id:return None
    try:
        if not datetime.fromisoformat(plan['created_at'])<=now<datetime.fromisoformat(plan['expires_at']):return None
    except (KeyError,TypeError,ValueError):return None
    refs=[r for r in plan['basis'].get('completed_refs',[]) if r.get('kind')=='PUBLIC_MESSAGE' and r.get('chat_id')==chat_id and r.get('role') in ('user','assistant','assistant_final')]
    if not refs:return None
    focused=active_request(prompt)
    # A demonstrative inside a specific, source-anchored rewording ("that
    # plucked string") need not be reduced to a neutral "that" continuation.
    # The ordinary anchored overlap below still has to justify the match.
    if needs_completed_context(focused) and len(set(distinctive_words(focused)))<2:
        if not previous:return None
        try:
            age=(now-datetime.fromisoformat(previous['timestamp'].replace('Z','+00:00'))).total_seconds()
            if not 0<=age<86400:return None
        except (KeyError,ValueError,TypeError,AttributeError):return None
        if any(r.get('message_sha256')==hashlib.sha256(previous['text'].encode()).hexdigest() for r in refs) or reviewed_context_scope(plan,chat_id,previous['text'],now)=='REVIEWED_REQUEST_REWORDING':return 'REVIEWED_REQUEST_CONTINUATION'
        return None
    if withdrawn_scope(prompt) or scope_redirection(prompt):return None
    wanted=scope_terms(focused)
    anchors=plan['basis'].get('conversation_anchors',[])
    # Existing plans retain exact source-bound user quotations; these can serve
    # as conservative anchors until the next ordinary reviewer writes full ones.
    anchors=[*anchors,*[{'ref':e['ref'],'terms':terms(' '.join(distinctive_words(e['quote'])))} for c in plan.get('candidates',[]) for e in c.get('evidence',[]) if e.get('ref') in refs]]
    for anchor in anchors:
        if anchor.get('ref') not in refs:continue
        shared=wanted&set(anchor.get('terms',[]))
        if len(shared)>=2 and len(shared)*2>=len(wanted):return 'REVIEWED_REQUEST_REWORDING'
    # The reviewer's free account of this activity is itself a provisional
    # contextual interpretation. Use it as a scope hint, never as source proof
    # or authority. Receiver, expiry, dependencies and candidate support remain
    # separate composition gates; known other subjects already take precedence.
    shared=wanted&scope_terms(plan.get('activity_description',''))
    if len(shared)>=3 and len(shared)*2>=len(wanted):return 'REVIEWED_ACTIVITY_DESCRIPTION'
    # One completed exchange can introduce names/title wording absent from the
    # older review. Bind both messages, not just a plausible assistant sentence.
    if isinstance(previous,dict) and previous.get('status')=='AVAILABLE':
        reply=previous.get('reply');request_ref=previous.get('request_ref');turn_id=previous.get('turn_id')
        if not isinstance(reply,dict) or not isinstance(request_ref,dict):return None
        reply_ref=reply.get('ref')
        if (not isinstance(reply_ref,dict) or not isinstance(turn_id,str) or not turn_id.strip()
                or not isinstance(previous.get('text'),str) or not isinstance(reply.get('text'),str)):return None
        try:age=(now-datetime.fromisoformat(previous['timestamp'].replace('Z','+00:00'))).total_seconds()
        except (KeyError,TypeError,ValueError,AttributeError):return None
        if (not 0<=age<86400 or reply.get('complete') is not True
                or any(ref.get('kind')!='PUBLIC_MESSAGE' or ref.get('chat_id')!=chat_id
                       or ref.get('turn_id')!=turn_id for ref in (request_ref,reply_ref))
                or request_ref.get('role')!='user' or reply_ref.get('role')!='assistant'
                or request_ref.get('message_sha256')!=hashlib.sha256(previous.get('text','').encode()).hexdigest()
                or reply_ref.get('message_sha256')!=hashlib.sha256(reply.get('text','').encode()).hexdigest()
                or withdrawn_scope(previous['text']) or scope_redirection(previous['text'])):return None
        strong=lambda text:scope_terms(text)-{'as','happen'}
        current=strong(focused);prior=strong(active_request(previous['text']))
        anchored_prior=any(len(prior&set(a.get('terms',[])))>=2 and len(prior&set(a.get('terms',[])))*2>=len(prior)
                           for a in anchors if a.get('ref') in refs)
        current_anchors=set().union(*(set(a.get('terms',[])) for a in anchors if a.get('ref') in refs))
        shared_reply=current&strong(reply['text'])
        if (anchored_prior and len(current&prior)>=2 and len(current&current_anchors)>=2
                and len(shared_reply)>=3 and len(shared_reply)*2>=len(current)):
            return 'REVIEWED_COMPLETED_REPLY_CONTINUATION'
    return None

def select_shared_snapshot(config,chat_id,prompt,*,now=None,decision_details=None,discovery_deadline=None,on_stage=None,focus=None):
    if discovery_deadline is not None and (type(discovery_deadline) not in (int,float) or not math.isfinite(discovery_deadline)):raise ValueError('DISCOVERY_DEADLINE')
    import copy,sys
    from attention import read_attention,read_context_feedback,digest,address_key
    from hub_sources import HubSources,exact_ref
    from lumen_core.continuity_membership import delivery_decision,require_scope
    from review_runtime import handoff_module
    def bounded(path,limit):
        with Path(path).open('rb') as stream:raw=stream.read(limit+1)
        if len(raw)>limit:raise ValueError('COMPOSITION_SOURCE_LIMIT')
        return json.loads(raw)
    reg=bounded(config['composition']['registry_path'],65536);scope=delivery_decision(reg,chat_id);require_scope(reg,chat_id,scope.get('basis'))
    if reg.get('enabled') is not True:raise ValueError('COMPOSITION_DISABLED')
    receiver={'chat_id':chat_id,'host_id':reg['source_host_id'],'root':reg['live_root'],'membership_basis':scope.get('basis')}
    cache=bounded(Path(reg['runtime_path'])/'cache.json',524288)
    if cache.get('store_id')!=reg['workspace_store_id'] or cache.get('source_host_id')!=reg['source_host_id'] or cache.get('project_id')!=reg['project_id']:raise ValueError('COMPOSITION_CACHE_IDENTITY')
    current=handoff_module('select').select_handoffs(cache,chat_id,prompt,now or datetime.now(timezone.utc),authorized_member=scope['status']=='ACTIVE')
    if current['status']!='AVAILABLE':raise ValueError('COMPOSITION_STATE_PENDING')
    from conversation_scope import resolve_conversation_scope,last_completed_request,needs_completed_context,recruitment_context
    moment=now or datetime.now(timezone.utc)
    from contextual_query import checked_focus,reopen_focus_context
    upstream_focus=checked_focus(focus,chat_id,prompt,cache,moment)
    resolved=resolve_conversation_scope(cache,chat_id,prompt or '',moment);previous=None;previous_checked=False
    def read_previous_once():
        nonlocal previous,previous_checked
        if not previous_checked:
            previous_checked=True
            if on_stage:on_stage('PUBLIC_CONTEXT')
            try:previous=reopen_focus_context(reg,upstream_focus) if upstream_focus and upstream_focus.get('public_refs') else last_completed_request(reg,chat_id)
            except (OSError,ValueError,TypeError):pass
        return previous
    if not resolved['subject_keys'] and (needs_completed_context(prompt or '') or any(s.get('chat_id')==chat_id for s in cache.get('conversation_scopes',[]))):
        read_previous_once()
        resolved=resolve_conversation_scope(cache,chat_id,prompt or '',moment,previous=previous)
    query=subject_words(prompt or '');matches=resolved['subject_keys']
    # Unknown or new specific topics do not inherit an unrelated saved plan.
    continuation=resolved['basis'] in ('COMPLETED_USER_CONTINUATION','COMPLETED_CONTEXT_TERM_OVERLAP')
    plan=None;basis={}
    if on_stage:on_stage('VALIDATE_REVIEW')
    try:
        saved=read_attention(reg,chat_id,now=now);plan=saved.get('plan')
        if plan:basis=bounded(Path(saved['path']).with_name('basis.json'),4096)
    except (OSError,ValueError,KeyError,TypeError):pass
    subject_basis=resolved['basis']
    plan_current=bool(plan and reg.get('association_sources',{}).get('enabled')
                      and basis.get('plan_sha256')==digest(plan)
                      and basis.get('catalog_head')==cache['catalog_head'])
    # A specific request already judged by this receiver's reviewer has an exact
    # completed-public source binding. Do not require its shorthand to repeat a
    # handoff label. This is neither synonym inference nor a general fallback;
    # explicit other-subject matches and all plan/dependency gates still stand.
    if not matches and not continuation and plan_current:
        prompt_sha=hashlib.sha256((prompt or '').encode()).hexdigest()
        if any(r.get('kind')=='PUBLIC_MESSAGE' and r.get('chat_id')==chat_id and r.get('role')=='user' and r.get('message_sha256')==prompt_sha for r in plan.get('basis',{}).get('completed_refs',[])):
            matches=list(plan.get('subject_keys',[]));subject_basis='REVIEWED_COMPLETED_REQUEST'
        else:
            # The current public completion is opened only when neutral context
            # needs it; specific rewording uses already source-bound plan data.
            if previous is None and needs_completed_context(prompt or ''):
                read_previous_once()
            anchored=reviewed_context_scope(plan,chat_id,prompt or '',moment,previous=previous)
            # Only requests with an existing review's source anchors need this
            # extra context check; unrelated specific topics stay scan-free.
            if not anchored and previous is None:
                from conversation_scope import scope_terms,scope_redirection
                wanted=scope_terms(prompt or '')-{'as','happen'}
                refs=plan['basis'].get('completed_refs',[])
                anchors=[a for a in plan['basis'].get('conversation_anchors',[]) if a.get('ref') in refs
                         and a['ref'].get('kind')=='PUBLIC_MESSAGE' and a['ref'].get('chat_id')==chat_id]
                shared=set().union(*(set(a.get('terms',[])) for a in anchors))&wanted
                if len(shared)>=2 and not withdrawn_scope(prompt or '') and not scope_redirection(prompt or ''):
                    read_previous_once();anchored=reviewed_context_scope(plan,chat_id,prompt or '',moment,previous=previous)
            if anchored:
                matches=list(plan.get('subject_keys',[]));subject_basis=anchored;continuation=True
                if anchored=='REVIEWED_COMPLETED_REPLY_CONTINUATION':
                    resolved['source_refs']=[previous['request_ref'],previous['reply']['ref']]
    if withdrawn_scope(prompt or ''):
        matches=[];continuation=False;subject_basis='EXPLICIT_SCOPE_WITHDRAWAL'
    ws=WorkspaceStore(reg['workspace_path'])
    def forbidden(*args,**kwargs):raise ValueError('COMPOSITION_INDEX_REBUILD_REQUIRED')
    reader=HubSources(reg,chat_id,ws,forbidden,require_cached_index=True);candidates=[];catalogs=[];discovery={}
    recruitment=recruitment_context(prompt or '',previous,now=moment.astimezone())
    named_subject=subject_basis in ('CURRENT_SUBJECT_LABELS','COMMITTED_HANDOFF_ANCHOR')
    def focus_recruitment(activity=None):
        public=recruitment_context(prompt or '',previous,now=moment.astimezone())
        if public.get('query_policy')=='CONTEXT_ONLY':return public
        # Exact public reference context owns its query. A broader reviewed
        # activity remains an attributed judgment, not a replacement subject.
        # A newly named current topic still keeps its explicit label route.
        if (public.get('basis')=='COMPLETED_PUBLIC_REPLY'
                and (public.get('context_plan',{}).get('kind')=='CONTINUATION_REFERENCE'
                     or not named_subject)):
            return public
        value=recruitment_context(prompt or '',previous,activity_hint=activity,now=moment.astimezone()) if activity else public
        if (named_subject and needs_completed_context(prompt or '')) or activity:
            from contextual_query import subject_query_labels
            labels=subject_query_labels(matches)
            if labels:
                temporal=(value.get('context_plan') or {}).get('temporal_scope')
                value.update(query=labels[0],subject_queries=labels,
                    context_plan={'kind':'CURRENT_SUBJECT' if named_subject else 'REVIEWED_FOCUS',
                                  'subject_queries':labels,'focus':(prompt if named_subject else activity)[:600],
                                  'temporal_scope':temporal,'context_status':'CURRENT_SUBJECT' if named_subject else 'QUALIFIED_REVIEWED_ACTIVITY'})
        return value
    recruitment=focus_recruitment()
    activity_hint=None
    if reg.get('association_sources',{}).get('enabled'):
        if on_stage:on_stage('VALIDATE_CATALOG')
        # Every source must have the current owner cache. Never traverse/rebuild
        # catalog history in a prompt helper when a source index is missing.
        projections={};registered_reviewed=set()
        for source in reader.registration['sources']:
            index=bounded(source['index_path'],8*1024*1024);manifest_note=ws.get(source['manifest_note_id']);manifest=json.loads(manifest_note['body'])
            if index['head']!=manifest['catalog_head'] or digest(index['entries'])!=manifest['index_sha256']:raise ValueError('COMPOSITION_INDEX_REBUILD_REQUIRED')
            mapping=ws.get(source['map_note_id']);projection={'source':source_record(mapping,ws.store_id,max_chars=32000)['ref']};projections[source['source_id']]=projection
            catalogs.append({'source_id':source['source_id'],'catalog_ref':exact_ref(source_record(manifest_note,ws.store_id,max_chars=32000)['ref'])})
            if plan:
                for c in plan['candidates']:
                    a=c['address']
                    if (a['store_id'],a['owning_chat_id'],a['catalog_ref']['object_id'])!=(source['store_id'],source['owning_chat_id'],source['manifest_note_id']):continue
                    key=address_key(a);registered_reviewed.add(key);entry=index['entries'].get(a['association_id'])
                    if not entry or exact_ref(entry['ref'])!=a['exact_note_ref']:basis.setdefault('candidate_validity',{})[key]='ASSOCIATION_CHANGED';continue
                    store=AssociationStore(ws,forbidden,forbidden,source['owning_chat_id'],Path(source['index_path']),read_only=True,max_catalog_commits=0);association=store.get(entry)[0]
                    if not map_binding_current(association,projection):basis.setdefault('candidate_validity',{})[key]='MAP_SOURCE_CHANGED'
        if plan:
            for candidate in plan['candidates']:
                key=address_key(candidate['address'])
                if key not in registered_reviewed:basis.setdefault('candidate_validity',{})[key]='SOURCE_UNREGISTERED'
            plan_current=plan_current and all(basis.get('candidate_validity',{}).get(address_key(c['address']))=='VALID' for c in plan['candidates'])
        if not plan_current and (subject_basis or '').startswith('REVIEWED_'):
            matches=[];continuation=False;subject_basis='REVIEWED_DEPENDENCY_CHANGED'
        context_keys=matches or ((plan or {}).get('subject_keys',[]) if continuation else [])
        context_text=' '.join(s.get('selection_text','') for s in cache['subjects'] if s['subject_key'] in context_keys)[:6000]
        if previous is None and needs_completed_context(prompt or ''):
            read_previous_once()
        activity_hint=None
        if needs_completed_context(prompt or '') and plan_current and (continuation or subject_basis=='REVIEWED_COMPLETED_REQUEST') and set(matches).intersection(plan.get('subject_keys',[])):
            activity_hint=plan.get('activity_description')
        recruitment=focus_recruitment(activity_hint)
        if recruitment.get('basis')=='COMPLETED_PUBLIC_REPLY':activity_hint=None
        subject_queries=recruitment.get('subject_queries')
        if subject_queries is not None:
            queries=[{'reason':'completed-public-subject','query':q,'require_all_terms':True,'min_terms':len(terms(q))} for q in subject_queries]
        else:
            queries=[{'reason':'current-prompt','query':recruitment['query'] or ' '.join(context_keys),'require_all_terms':recruitment['require_all_terms'],'min_terms':recruitment['min_terms']}]
        if context_text and (subject_queries is None or subject_queries):queries.append({'reason':'current-handoff-state','query':context_text})
        if on_stage:on_stage('DISCOVERY')
        def discovery_check():
            if discovery_deadline is not None and time.monotonic()>=discovery_deadline:raise LookupDeadline('DISCOVERY_TIME_BUDGET')
        try:
            found=reader.lookup(queries,limit=10,max_bytes=24000,projection='foreground',match_scope='compact',include_recruitment=True,**({'deadline':discovery_deadline} if discovery_deadline is not None else {}));discovery=discovery_metadata(found,reader.registration['sources'])
            for c in found['candidates']:
                a=c['association'];candidates.append(dict(a,address=copy.deepcopy(c['address']),origin='CURRENT_PROMPT',recruitment=copy.deepcopy(c.get('recruitment',{})),qualification=a.get('source_qualification',c.get('qualification','Tentative authored branch.'))))
            known={address_key(c['address']) for c in candidates};known_local={(c['address']['store_id'],c['address']['owning_chat_id'],c['address']['association_id']) for c in candidates};linked=None;linked_parent=None;probes=0
            for candidate in found['candidates'][:2]:
                for ident in candidate['association'].get('related_ids',[]):
                    discovery_check()
                    if not ident.startswith('A') or (candidate['address']['store_id'],candidate['address']['owning_chat_id'],ident) in known_local:continue
                    if probes>=2:break
                    probes+=1
                    branch=reader.related(candidate['address'],ident)
                    if branch and address_key(branch['address']) not in known:linked=branch;linked_parent=candidate;break
                if linked:break
            discovery_check()
            if linked:
                parent_note=linked_parent['address']['exact_note_ref']
                trail={'kind':'RELATED_BRANCH','parent':{'id':linked_parent['address']['association_id'],'note':[parent_note['object_id'],parent_note['revision'],parent_note['content_sha256']]},'parent_recruitment':copy.deepcopy(linked_parent.get('recruitment',{})),'link_qualification':linked_parent['association'].get('related_id_qualification'),'qualification':'Existing-link navigation; current usefulness is unreviewed.'}
                a=linked['association'];candidates.append(dict(a,address=copy.deepcopy(linked['address']),origin='RELATED_BRANCH',recruitment=trail,qualification=a.get('source_qualification',linked.get('qualification','Tentative authored branch.'))))
        except LookupDeadline:
            # Discard incomplete discovery/ranking, never its source guards.
            # The existing composer alone decides if reviewed context fits now.
            candidates=[]
            discovery={'discovery_status':'PENDING_DEADLINE','discovery_gaps':[{'code':'DISCOVERY_TIME_BUDGET'}],
                       'discovery_omitted_count':None,'discovery_continuation':None}
    elif plan:
        basis['candidate_validity']={address_key(c['address']):'SOURCE_DISABLED' for c in plan['candidates']}
    state={'subject_keys':matches,'subject_basis':subject_basis,'scope_source_refs':resolved['source_refs'],'continuation':continuation,'cache_generation':cache['generation'],'catalog_head':cache['catalog_head'],'basis':basis}
    from contextual_query import make_focus,focus_correction
    correction=focus_correction(prompt or '')
    if correction:recruitment={'query':'','basis':'FOCUS_CORRECTION_PENDING','subject_queries':[],'min_terms':0,'require_all_terms':False}
    state['focus_correction']=correction
    question=prompt or ''
    focus=(upstream_focus if not correction else None) or make_focus(chat_id,prompt or '',cache,moment,subjects=[] if correction else matches,
        question=question,recruitment=recruitment,previous=previous,
        status='CORRECTION_PENDING' if correction else None,
        interpretation_source=basis.get('plan_sha256') if activity_hint else None)
    state['discovery_metadata']=discovery
    state['route_metadata']={'catalogs':catalogs,'note_id':catalogs[0]['catalog_ref']['object_id'] if catalogs else None,'revision':catalogs[0]['catalog_ref']['revision'] if catalogs else None,'membership_basis':scope.get('basis')}
    if on_stage:on_stage('COMPOSE')
    feedback=read_context_feedback(reg,chat_id)
    out=compose_cues(receiver,prompt or '',state,plan,{'candidates':candidates,'catalogs':catalogs},feedback['suppressions'],{'max_bytes':5400,'max_cues':4,'reviewed_only':config['composition'].get('reviewed_selection',False),'discovery_limit':config['composition'].get('discovery_limit',0)},now or datetime.now(timezone.utc),decision_details=decision_details)
    if config['composition'].get('source_previews') is True:
        if discovery.get('discovery_status')=='PENDING_DEADLINE':out['source_previews_status']='PENDING_DEADLINE'
        else:attach_source_previews(out,reader,max_bytes=5400)
    out['conversation_focus']=focus
    out['note_id']=catalogs[0]['catalog_ref']['object_id'] if catalogs else None;out['revision']=catalogs[0]['catalog_ref']['revision'] if catalogs else None
    out['decision_receipt']['catalogs']=catalogs
    out['membership_basis']=scope.get('basis')
    if len(canonical(compact_cue_snapshot(out,for_budget=True)).encode())>5600:raise ValueError('COMPOSITION_ROUTE_BUDGET')
    require_scope(reg,chat_id,scope.get('basis'));return out

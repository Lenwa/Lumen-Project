"""Bounded local rollout receipt checks. This module grants no execution rights."""
import copy
from lumen_core.continuity_contract import validate_registry,digest

def _bound(record,key):
    return isinstance(record,dict) and record.get(key)==digest({k:v for k,v in record.items() if k!=key})

def _reason(reg,route):
    if route.get('environment')!='LOCAL_CODEX':return 'UNACCEPTED_ENVIRONMENT'
    chat=route.get('chat_id');source=reg['source_chats'].get(chat)
    if source is None:return 'IDENTITY_NOT_REGISTERED'
    if chat not in reg['allowed_receiving_chat_ids']:return 'DELIVERY_DISABLED'
    baseline=reg.get('local_rollout',{}).get('baselines',{}).get(chat)
    if not baseline or route.get('source_metadata_sha256')!=source['session_metadata_sha256'] or route.get('baseline_cut')!=baseline['completed_turn_id']:return 'BASELINE_MISMATCH'
    native=route.get('native_delivery');use=route.get('use_assessment')
    if not _bound(native,'observation_id') or native.get('status')!='NATIVE_CONTEXT_OBSERVED' or native.get('chat_id')!=chat:return 'NATIVE_DELIVERY_UNVERIFIED'
    ref=native.get('native_ref',{})
    if ref.get('store_id')!=chat or ref.get('source_path')!=source['transcript_path'] or ref.get('session_metadata_sha256')!=source['session_metadata_sha256'] or ref.get('cwd')!=source['cwd']:return 'NATIVE_IDENTITY_MISMATCH'
    if not _bound(use,'assessment_id') or use.get('observation_id')!=native['observation_id'] or use.get('use_status')!='USE_OBSERVED' or not use.get('support'):return 'USE_NOT_VERIFIED'
    response=use.get('response_ref',{})
    if response.get('kind')!='PUBLIC_MESSAGE' or response.get('chat_id')!=chat or response.get('turn_id')!=native.get('turn_id'):return 'RESPONSE_IDENTITY_MISMATCH'
    publication=route.get('publication',{});handoff=publication.get('handoff_ref',{});readback=route.get('handoff_readback',{})
    if publication.get('phase')!='PUBLISHED' or handoff.get('kind')!='NOTE' or handoff.get('store_id')!=reg['workspace_store_id'] or not isinstance(handoff.get('revision'),int) or handoff['revision']<1 or not handoff.get('content_sha256'):return 'PUBLICATION_UNVERIFIED'
    if readback.get('readback_verified') is not True or readback.get('source_chat_id')!=chat or readback.get('handoff_ref')!=handoff:return 'HANDOFF_READBACK_MISMATCH'
    rollback=route.get('rollback',{})
    if rollback.get('status')!='PASS_RESTORED' or rollback.get('chat_id')!=chat or rollback.get('disabled_native_status') not in ('NOT_OBSERVED','NATIVE_HANDOFF_ABSENT') or rollback.get('restored_selector_status')!='AVAILABLE':return 'ROLLBACK_UNVERIFIED'
    return None

def check_rollout_scope(registry,route_receipts):
    reg=validate_registry(registry);supported=[];blocked=[];seen=set()
    for route in route_receipts:
        chat=route.get('chat_id')
        if not isinstance(chat,str) or not chat or chat in seen:raise ValueError('Distinct route identities required')
        seen.add(chat);reason=_reason(reg,route)
        if reason:blocked.append({'route':copy.deepcopy(route),'reason':reason})
        else:supported.append(copy.deepcopy(route))
    return {'supported_routes':supported,'blocked_routes':blocked,'qualification':'Owner-verified receipt bindings; no new authority, access, or causal benefit is inferred.'}

def operational_status(control,state,source_gap_count=0):
    if not control.get('enabled',False) or control.get('stop_requested'):return 'STOPPED'
    if state.get('automatic_review_pause'):return 'USAGE_REVIEW_REQUIRED'
    status=state.get('status')
    if status=='source_blocked':return 'SOURCE_BLOCKED'
    if status=='error':return 'ERROR'
    if status=='publication_wait' or state.get('handoff_inflight'):return 'PUBLICATION_PENDING'
    if status=='daily_limit':return 'DAILY_LIMIT'
    if status=='ready':return 'READY_WITH_SOURCE_GAPS' if source_gap_count else 'READY'
    return 'REVIEWING' if state.get('inflight') else 'UNKNOWN'


def check_hub_acceptance(receipts,criteria):
    """Aggregate separately verified owner receipts; never infer use from delivery.

    Readers/attributed review establish the evidence before calling this pure
    checker. A self-consistent digest is an integrity binding, not authenticity.
    """
    statuses={'encounter':'COMPLETED_PUBLIC_SOURCE_OBSERVED','membership':'AUTOMATIC_JOIN_VERIFIED',
              'first_completion':'FIRST_COMPLETION_RETAINED','publication':'PUBLISHED_READBACK_VERIFIED',
              'review':'REVIEWED_SOURCE_BOUND','native_delivery':'NATIVE_CONTEXT_OBSERVED',
              'use':'USE_OBSERVED','return':'LATER_RECEIVER_RETURN_VERIFIED'}
    if not isinstance(criteria,dict) or not isinstance(receipts,list) or len(receipts)>256:raise ValueError('HUB_ACCEPTANCE_LIMIT')
    chats=criteria.get('required_chats');legs=criteria.get('required_legs')
    if not isinstance(chats,list) or not 1<=len(chats)<=64 or any(not isinstance(c,str) or not c for c in chats) or len(set(chats))!=len(chats):raise ValueError('HUB_ACCEPTANCE_CHATS')
    if not isinstance(legs,list) or not legs or any(not isinstance(k,str) or k not in statuses for k in legs) or len(set(legs))!=len(legs):raise ValueError('HUB_ACCEPTANCE_LEGS')
    seen=set();verified=[];unmet=[]
    for row in receipts:
        if not isinstance(row,dict) or not isinstance(row.get('chat_id'),str) or not isinstance(row.get('leg'),str):raise ValueError('HUB_RECEIPT_SHAPE')
        key=(row['chat_id'],row['leg'])
        if key in seen:raise ValueError('HUB_DUPLICATE_LEG')
        seen.add(key)
        ref=row.get('evidence_ref')
        if key[0] not in chats or key[1] not in legs:raise ValueError('HUB_RECEIPT_SCOPE')
        if not _bound(row,'receipt_sha256') or row.get('status')!=statuses[key[1]] or not isinstance(ref,dict) or not ref.get('kind') or not row.get('qualification'):
            unmet.append({'chat_id':key[0],'leg':key[1],'reason':'EVIDENCE_UNVERIFIED'});continue
        verified.append(copy.deepcopy(row))
    for chat in chats:
        for leg in legs:
            if (chat,leg) not in seen:unmet.append({'chat_id':chat,'leg':leg,'reason':'MISSING'})
    return {'status':'PARTIAL' if unmet else 'PASS','verified':verified,'unmet':unmet,
            'qualification':'Aggregated owner-verified evidence only. Caller must verify original sources, publication, native inclusion and attributed use separately. No causal benefit or broader adapter scope inferred.'}

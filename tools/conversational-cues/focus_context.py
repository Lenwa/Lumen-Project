"""Checked per-request navigation before optional association selection."""
import json
from datetime import datetime,timezone
from pathlib import Path

def prepare_focus(registry_path,chat_id,prompt,*,now=None):
    from lumen_core.continuity_contract import validate_registry,receiving_chat_ids
    from lumen_core.continuity_membership import bounded,delivery_decision,require_scope
    from conversation_scope import resolve_conversation_scope,last_completed_request,needs_completed_context,recruitment_context
    from contextual_query import make_focus,focus_correction
    if not isinstance(prompt,str) or not prompt.strip() or len(prompt.encode())>24000:raise ValueError('FOCUS_PROMPT')
    reg=validate_registry(bounded(registry_path,65536))
    if reg['enabled'] is not True:raise ValueError('COMPOSITION_DISABLED')
    scope=delivery_decision(reg,chat_id);require_scope(reg,chat_id,scope.get('basis'))
    if scope['status'] not in ('ACTIVE','LEGACY'):raise ValueError('FOCUS_RECEIVER_SCOPE')
    cache=bounded(Path(reg['runtime_path'])/'cache.json',524288)
    for field,owner in [('project_id','project_id'),('store_id','workspace_store_id'),('source_host_id','source_host_id'),('projects','projects')]:
        if cache.get(field)!=reg[owner]:raise ValueError('CACHE_IDENTITY_MISMATCH')
    if cache.get('allowed_chat_ids')!=receiving_chat_ids(reg):raise ValueError('RECEIVER_SCOPE_MISMATCH')
    moment=now or datetime.now(timezone.utc);previous=None
    resolved=resolve_conversation_scope(cache,chat_id,prompt,moment)
    if not resolved['subject_keys'] and (needs_completed_context(prompt) or any(s.get('chat_id')==chat_id for s in cache.get('conversation_scopes',[]))):
        try:previous=last_completed_request(reg,chat_id)
        except (OSError,ValueError,TypeError):pass
        resolved=resolve_conversation_scope(cache,chat_id,prompt,moment,previous=previous)
    recruitment=recruitment_context(prompt,previous,now=moment.astimezone())
    correction=focus_correction(prompt)
    if correction:recruitment={'query':'','basis':'FOCUS_CORRECTION_PENDING','subject_queries':[],'min_terms':0,'require_all_terms':False}
    focus=make_focus(chat_id,prompt,cache,moment,subjects=[] if correction else resolved['subject_keys'],question=prompt,recruitment=recruitment,previous=previous,status='CORRECTION_PENDING' if correction else None)
    require_scope(reg,chat_id,scope.get('basis'))
    latest=validate_registry(bounded(registry_path,65536));require_scope(latest,chat_id,scope.get('basis'))
    return focus

"""Pure subject-delta projection and bounded selection; no I/O, model or network calls."""
import copy
import json
import re
from datetime import datetime,timezone
from lumen_core.continuity_contract import COLLECTIONS,canonical,digest,validate_handoff,validate_registry,receiving_chat_ids

QUALIFICATION='Authored working context, not authority or permission. Source gaps and pending work remain; attention/use not established.'


def byte_size(value):return len(json.dumps(value,ensure_ascii=False,allow_nan=False).encode('utf-8'))


def _unique_refs(refs):return list({canonical(ref):copy.deepcopy(ref) for ref in refs}.values())


def fold_subject(handoffs):
    """Fold exact-note envelopes, preserving every leaf of each lifecycle branch."""
    if not handoffs:raise ValueError('Subject fold requires committed handoffs')
    nodes={};children={};groups={};history=[];identity=None;related=[];refs=[];summaries=[];chats=[]
    for envelope in handoffs:
        h=validate_handoff(envelope['handoff']);ref=envelope['handoff_ref']
        if (ref.get('kind')!='NOTE' or not ref.get('store_id') or not ref.get('object_id')
                or type(ref.get('revision')) is not int or not ref.get('content_sha256')):
            raise ValueError('Exact handoff NOTE reference required')
        scope=(h['project_id'],h['subject_key'])
        if identity is None:identity=scope
        if identity!=scope:raise ValueError('Mixed subject/project fold')
        refs.append(ref);chats.append(h['source_chat_id']);related.extend(h['related_subjects'])
        summaries.append({'text':h['summary'],'author':h['author'],'created_at':h['created_at'],'source_ref':ref})
        for collection in COLLECTIONS:
            for item in h[collection]:
                key=(canonical(ref),item['item_id'])
                if key in nodes:raise ValueError('Duplicate exact item node')
                node=copy.deepcopy(item)
                node.update(collection=collection,item_ref={'note_ref':copy.deepcopy(ref),'item_id':item['item_id']},
                            provenance={'author':h['author'],'created_at':h['created_at'],'source_chat_id':h['source_chat_id'],
                                        'handoff_id':h['handoff_id'],'handoff_ref':copy.deepcopy(ref)})
                prior=item['previous_ref']
                if prior:
                    parent=(canonical(prior['note_ref']),prior['item_id'])
                    if parent not in nodes or nodes[parent]['collection']!=collection:raise ValueError('Exact previous item is outside this subject/collection')
                    children.setdefault(parent,[]).append(key)
                    from lumen_core.conditional_continuity import check_revision
                    check_revision(item,nodes[parent])
                from lumen_core.decision_continuity import check_lineage
                check_lineage(node,nodes,canonical)
                nodes[key]=node;groups.setdefault((collection,item['item_id']),[]).append(key);history.append(node)
    output={name:[] for name in COLLECTIONS};closed=[];conflicts=[]
    for (collection,item_id),keys in groups.items():
        leaves=[nodes[key] for key in keys if not children.get(key)]
        for node in leaves:
            if node['operation']=='close':closed.append(node)
            else:output[collection].append(node)
        if len(leaves)>1:
            conflicts.append(dict(item_id=item_id,collection=collection,conflict_id=digest([identity,collection,item_id])[:24],
                                  status='UNRESOLVED',source_refs=_unique_refs(n['provenance']['handoff_ref'] for n in leaves),
                                  branches=[copy.deepcopy(n['item_ref']) for n in leaves],
                                  qualification='Competing lifecycle leaves; no timestamp winner. Open branches and boundaries remain.'))
    # Authored conflicts also retain their provenance; derived conflicts never close them.
    output['unresolved_conflicts']=conflicts+output['unresolved_conflicts']
    return dict(project_id=identity[0],subject_key=identity[1],subject_id=digest(identity)[:24],**output,
                closed_items=closed,history=history,related_subjects=list(dict.fromkeys(related)),
                source_refs=_unique_refs(refs),source_chat_ids=list(dict.fromkeys(chats)),summaries=summaries,
                as_of=summaries[-1]['created_at'],qualification=QUALIFICATION)


def _card(subject,manifest,limit):
    active=[item for name in COLLECTIONS if name!='unresolved_conflicts' for item in subject[name]]
    routes=_unique_refs(item['provenance']['handoff_ref'] for item in active)
    for conflict in subject['unresolved_conflicts']:
        routes=_unique_refs(routes+([conflict['provenance']['handoff_ref']] if 'provenance' in conflict else conflict.get('source_refs',[])))
    if not routes:routes=subject['source_refs'][-1:]
    card=dict(subject_id=subject['subject_id'],subject_key=subject['subject_key'],mode='STATE',as_of=subject['as_of'],
              items=[{key:item[key] for key in ('item_id','collection','statement')} | {key:copy.deepcopy(item[key]) for key in ('kind','decision','continuation') if key in item} | {
                     'author':item['provenance']['author'],'created_at':item['provenance']['created_at'],
                     'evidence_state':item.get('evidence_state','authored_item')} for item in active],
              source_refs=routes,has_conflicts=bool(subject['unresolved_conflicts']),
              closed_item_count=len(subject['closed_items']),qualification=QUALIFICATION)
    if byte_size(card)>limit or subject['unresolved_conflicts']:
        card.pop('items');card['mode']='CONFLICT_POINTER' if subject['unresolved_conflicts'] else 'OPEN_SUBJECT'
        card['open_item_count']=len(active);card['conflict_count']=len(subject['unresolved_conflicts'])
        card['detail']='Open the exact source notes for the complete subject and its branches.'
        if byte_size(card)>limit:
            card['source_refs']=[copy.deepcopy(manifest)] if manifest else []
            card['inline_routes_omitted']=len(routes)
            card['detail']='Open this exact catalog manifest, then follow this subject in its committed journal chain; all branches remain stored.'
    if not card['source_refs'] or byte_size(card)>limit:raise ValueError('Required subject pointer exceeds card budget')
    return card


def build_cache(catalog,coverage,registry,now):
    registry=validate_registry(registry)
    if now.tzinfo is None:raise ValueError('Aware generation time required')
    if catalog['project_id']!=registry['project_id'] or catalog['store_id']!=registry['workspace_store_id']:
        raise ValueError('Cache catalog identity mismatch')
    if coverage.get('catalog_head',catalog['catalog_head'])!=catalog['catalog_head']:raise ValueError('Coverage catalog head mismatch')
    groups={}
    for envelope in catalog.get('handoffs',[]):
        h=validate_handoff(envelope['handoff'],registry=registry)
        groups.setdefault((h['project_id'],h['subject_key']),[]).append(envelope)
    subjects=[fold_subject(group) for _,group in sorted(groups.items())]
    active=[s for s in subjects if any(s[name] for name in COLLECTIONS)]
    limits=registry['limits']
    cards=[_card(s,catalog['manifest_ref'],limits.get('individual_card_utf8_bytes',1800)-64) for s in active]
    value=dict(schema='LUMEN-CONTINUITY-CACHE-1',compiler='M2',catalog_head=copy.deepcopy(catalog['catalog_head']),
               manifest_ref=copy.deepcopy(catalog['manifest_ref']),project_id=registry['project_id'],store_id=registry['workspace_store_id'],
               source_host_id=registry['source_host_id'],generated_at=now.astimezone(timezone.utc).isoformat(),
               allowed_chat_ids=receiving_chat_ids(registry),source_chat_ids=list(registry['source_chats']),projects=copy.deepcopy(registry['projects']),
               limits=copy.deepcopy(limits),handoff_count=catalog['handoff_count'],active_subject_count=len(active),
               ready_for_selection=bool(cards),subjects=subjects,cards=cards,coverage=copy.deepcopy(coverage),
               qualification=QUALIFICATION)
    if registry.get('background_publisher',{}).get('source_mode')=='eligible_members':
        # Source-summary inventory, not execution permission for these chats.
        value['source_chat_ids']=list(dict.fromkeys([*value['source_chat_ids'],*catalog.get('allowed_chat_ids',[])]))
        value['coverage_packet_mode']='receiver_only'
    if registry.get('association_sources',{}).get('enabled'):
        value['association_access']={'schema':'LUMEN-SHARED-ASSOCIATION-ROUTES-1','reader_route':'tools/conversational-cues/hub_sources.py',
            'sources':[{k:s[k] for k in ('source_id','store_id','owning_chat_id','manifest_note_id')} for s in registry['association_sources']['sources']],
            'attention_status':'PER_RECEIVER_READ_REQUIRED','attention_reader_route':'tools/conversational-cues/attention.py','qualification':'Shared source routes; saved receiver attention is separately available through its reader, and current handoff state remains separate. Foreground composition is a later gate.'}
    if registry.get('association_sources',{}).get('enabled'):
        import sys
        from pathlib import Path
        source=Path(__file__).resolve().parents[1]/'conversational-cues'
        if str(source) not in sys.path:sys.path.insert(0,str(source))
        from conversation_scope import compile_conversation_scopes
        value['conversation_scopes']=compile_conversation_scopes(catalog.get('handoffs',[]))
    from lumen_core.continuity_projection import bounded_projection
    result=bounded_projection(value,subjects,coverage,min(limits.get('cache_active_subject_heads',128),128),min(limits.get('cache_utf8_bytes',524288),524288))
    if registry.get('association_sources',{}).get('enabled'):
        import sys
        from pathlib import Path
        source=Path(__file__).resolve().parents[1]/'conversational-cues'
        if str(source) not in sys.path:sys.path.insert(0,str(source))
        from attention import refresh_attention_bases
        refresh_attention_bases(subjects,registry,result)
    return result


def valid_cache(cache):
    try:
        basic=(isinstance(cache,dict) and cache.get('schema')=='LUMEN-CONTINUITY-CACHE-1' and cache.get('compiler')=='M2'
                and isinstance(cache.get('cards'),list) and isinstance(cache.get('subjects'),list)
                and cache.get('generation')==digest({k:v for k,v in cache.items() if k!='generation'})
                and len((json.dumps(cache,ensure_ascii=False,indent=2,allow_nan=False)+'\n').encode('utf-8'))<=524288)
        if not basic:return False
        ids=[s['subject_id'] for s in cache['subjects']]
        if any(not isinstance(i,str) for i in ids) or len(set(ids))!=len(ids):return False
        if not isinstance(cache['coverage']['chats'],dict) or set(cache['coverage']['chats'])-set(cache.get('source_chat_ids',cache['allowed_chat_ids'])):return False
        for state in cache['coverage']['chats'].values():
            for key in ('pending_turn_ids','pending_detected_turn_ids','receipt_gaps'):
                if not isinstance(state[key],list):return False
        for subject in cache['subjects']:
            if not isinstance(subject['subject_key'],str) or not isinstance(subject['source_chat_ids'],list):return False
            for name in COLLECTIONS:
                if not isinstance(subject[name],list):return False
        for card in cache['cards']:
            if card['subject_id'] not in ids or not isinstance(card['as_of'],str) or byte_size(card)>1800:return False
            _age(card['as_of'],datetime.now(timezone.utc))
            if not card['source_refs'] or any(r.get('kind')!='NOTE' for r in card['source_refs']):return False
        return True
    except (ValueError,TypeError,UnicodeError,KeyError,AttributeError):return False


def _normal(text):return ' '.join(re.findall(r'\w+',text.casefold()))


def _age(value,now):
    instant=datetime.fromisoformat(value.replace('Z','+00:00'))
    seconds=(now-instant).total_seconds()
    return 'FUTURE_DATED' if seconds<0 else 'DATED' if seconds>=86400 else 'AS_OF_RECORDED_DATE'


def _packet_coverage(cache):
    result={}
    for chat,state in cache['coverage'].get('chats',{}).items():
        result[chat]={key:copy.deepcopy(state.get(key)) for key in ('source_read_cut','published_cut','delivered_cut','pending_turn_ids')}
        result[chat].update(pending_detected_count=len(state['pending_detected_turn_ids']),
                           receipt_gap_count=len(state['receipt_gaps']),reported_source_gaps=len(state.get('source_gaps',[])),
                           delivery_status='NOT_OBSERVED',use_status='NOT_ASSESSED')
        if cache.get('projection')=='BOUNDED_HEADS_1':
            count=state['counts']
            result[chat].update(pending_detected_count=count['pending_detected'],receipt_gap_count=count['receipt_gaps'],
                reported_source_gaps=count['reported_source_gaps'],pending_turn_count=count['pending_working'],details_ref=cache['projection_details_ref'])
    return result


def _select_handoffs(cache,chat_id,prompt,now,*,authorized_member=False,focus=None):
    """Deterministic lexical preview over an already committed local cache only."""
    if not isinstance(cache,dict) or not authorized_member and chat_id not in cache.get('allowed_chat_ids',[]):
        return {'status':'NOT_ALLOWED','cards':[]}
    if not valid_cache(cache) or not cache.get('ready_for_selection'):
        return {'status':'NOT_READY','cards':[],'qualification':'No valid projected cache; use the existing continuation.'}
    if now.tzinfo is None:raise ValueError('Aware selection time required')
    query=_normal(prompt or '');words=set(query.split());subjects={s['subject_id']:s for s in cache['subjects']}
    from pathlib import Path
    import sys
    route=str(Path(__file__).resolve().parents[1]/'conversational-cues')
    if route not in sys.path:sys.path.insert(0,route)
    from contextual_query import checked_focus,focus_correction
    focus=checked_focus(focus,chat_id,prompt,cache,now)
    focused=set(focus['subject_keys']) if focus else set()
    if focus:words=set(_normal(focus['question']+' '+focus['recruitment']['query']).split())
    from association_store import content_terms
    content_query=set(content_terms(focus['question']+' '+focus['recruitment']['query'])) if focus else set()
    ranks=[];useful=False
    for card in cache['cards']:
        if focus_correction(prompt or ''):continue
        subject=subjects[card['subject_id']]
        names=[subject['subject_key'],*subject['related_subjects']]
        names.extend(project for project,link in cache['projects'].items() if any(c in link['chat_ids'] for c in subject['source_chat_ids']))
        explicit=bool(query) and any(_normal(name) and ' '+_normal(name)+' ' in ' '+query+' ' for name in names)
        text=subject.get('selection_text',' '.join(item['statement'] for name in COLLECTIONS if name!='unresolved_conflicts' for item in subject[name]))
        if focus:
            scoped_names=[subject['subject_key'],*subject['related_subjects']]
            scoped_explicit=bool(query) and any(_normal(name) and ' '+_normal(name)+' ' in ' '+query+' ' for name in scoped_names)
            meaningful=content_query&set(content_terms(subject['subject_key']+' '+text))
            if not (subject['subject_key'] in focused or scoped_explicit or chat_id in subject['source_chat_ids'] or meaningful):continue
        overlap=len(words & set(_normal(subject['subject_key']+' '+text).split()))
        useful=useful or explicit or bool(overlap)
        ranks.append(((-int(subject['subject_key'] in focused),-int(explicit),-int(chat_id in subject['source_chat_ids']),-overlap,subject['subject_id']),card))
    packet=dict(schema='LUMEN-CONTINUITY-PACKET-1',status='AVAILABLE',chat_id=chat_id,catalog_head=copy.deepcopy(cache['catalog_head']),
                cache_generation=cache['generation'],generated_at=cache['generated_at'],overview=not useful,
                cards=[],selected_subject_ids=[],coverage=_packet_coverage(cache),qualification=QUALIFICATION,
                authoring_route='tools/continuity-handoffs/README.md')
    if cache.get('coverage_packet_mode')=='receiver_only':
        all_count=len(packet['coverage']);packet['coverage']={chat_id:packet['coverage'][chat_id]} if chat_id in packet['coverage'] else {}
        packet.update(coverage_scope='RECEIVER_ONLY; other source coverage remains in exact projection details',coverage_omitted_chat_count=all_count-len(packet['coverage']))
    if focus:packet['focus_basis']='SHARED_CONVERSATION_FOCUS'
    if focus_correction(prompt or ''):packet.update(focus_status='CORRECTION_PENDING',overview=False)
    if cache.get('association_access'):
        packet['association_access']=dict(copy.deepcopy(cache['association_access']),receiver_chat_id=chat_id)
    if cache.get('projection')=='BOUNDED_HEADS_1':
        packet.update(projection_details_ref=copy.deepcopy(cache['projection_details_ref']),
            projection_complete=cache['projection_complete'],omitted_subject_count=cache['omitted_subject_count'],
            details_route='tools/continuity-handoffs/publish.py projection-details --config config/continuity-handoffs.json --sha256 SHA --offset 0')
        if not cache['projection_complete']:packet['qualification']+=' Selection index is partial; open exact projection details and catalog before assuming no other relevant work.'
    # Reserve framing room for M3's delivery ID/digest/header inside the total cap.
    budget=min(cache['limits'].get('selected_packet_utf8_bytes_including_envelope',6144),6144)-512
    if byte_size(packet)>budget:
        for chat,state in packet['coverage'].items():
            count=state.get('pending_turn_count',len(state['pending_turn_ids']));state['pending_turn_ids']=[]
            state['pending_turn_count']=count
            state['details_ref']=cache.get('projection_details_ref',{'kind':'CONTINUITY_CACHE','generation':cache['generation'],'chat_id':chat})
        packet['qualification']+=' Pending IDs require the indicated exact cache generation.'
    if byte_size(packet)>budget:raise ValueError('Required coverage envelope exceeds packet budget')
    for _,original in sorted(ranks,key=lambda row:row[0]):
        card=copy.deepcopy(original);card['age_label']=_age(card['as_of'],now)
        if byte_size(card)>min(cache['limits'].get('individual_card_utf8_bytes',1800),1800):raise ValueError('Card exceeds display budget')
        candidate=copy.deepcopy(packet);candidate['cards'].append(card);candidate['selected_subject_ids'].append(card['subject_id'])
        if byte_size(candidate)<=budget:packet=candidate
        if len(packet['cards'])>=min(cache['limits'].get('selected_cards',3),3):break
    if not packet['cards'] and not focus_correction(prompt or ''):
        packet.update(status='NOT_READY',qualification='Required whole cards do not fit. Open the exact catalog source.',catalog_ref=copy.deepcopy(cache['manifest_ref']))
        if byte_size(packet)>budget:raise ValueError('Required source pointer exceeds packet budget')
    return packet


def select_handoffs(cache,chat_id,prompt,now,*,authorized_member=False,focus=None):
    try:return _select_handoffs(cache,chat_id,prompt,now,authorized_member=authorized_member,focus=focus)
    except (ValueError,KeyError,TypeError,AttributeError,UnicodeError):
        return {'status':'NOT_READY','cards':[],'qualification':'Malformed or over-budget projected cache; retain the existing continuation.'}

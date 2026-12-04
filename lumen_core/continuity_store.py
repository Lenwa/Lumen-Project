"""Model-free Workspace publication, with frozen requests and an atomic derived cache.

Local runtime files are trusted publisher state, not an adversarial signing service.
The dispatcher owns database mutation custody and exact operation replay. Publication
does not admit History, grant permission, assess model attention or enable delivery.
"""
import copy
import hashlib
import json
import sys
from pathlib import Path
from .continuity_contract import COLLECTIONS, all_refs, canonical, digest, validate_handoff, validate_registry
from .workspace_store import REFERENCE_FIELDS

_CHECKER=Path(__file__).resolve().parents[1]/'tools/continuation-checker'
if str(_CHECKER) not in sys.path:sys.path.insert(0,str(_CHECKER))
from checker import InstanceLock
from tracker import atomic_json


def _sha(text):return hashlib.sha256(text.encode('utf-8')).hexdigest()


def _reference(ws,note):
    return dict(kind='NOTE',store_id=ws.store_id,object_id=note['note_id'],revision=note['revision_no'],content_sha256=note['content_sha256'])


def _native_refs(handoff):
    refs=all_refs(handoff)
    for collection in COLLECTIONS:
        for item in handoff[collection]:
            if item['previous_ref']:refs.append(item['previous_ref']['note_ref'])
            from .decision_continuity import root_refs
            refs.extend(root_refs(item))
    result=[]
    for ref in refs:
        if ref.get('kind')=='NOTE':
            native=dict(role='SOURCE',target_kind='NOTE',target_store_id=ref['store_id'],target_id=ref['object_id'],
                        target_revision=ref['revision'],target_sha256=ref['content_sha256'],
                        qualification='Exact authored Workspace revision; not independent corroboration or permission.')
        elif ref.get('kind')=='HISTORY_EVENT' and ref.get('store_id') and ref.get('object_id'):
            native=dict(role='SOURCE',target_kind='HISTORY_EVENT',target_store_id=ref['store_id'],target_id=ref['object_id'],
                        qualification='Exact History route retained; this publication does not certify its use or meaning.')
        else:
            native=dict(role='SOURCE',target_kind='EXTERNAL_SOURCE',target_id=canonical(ref),
                        qualification='Attributed source locator; source custody is distinct from truth, use and permission.')
        if native not in result:result.append(native)
    return result


def reference_cache(catalog):
    """M1 transport proof only. Subject folding and selection belong to M2."""
    return dict(schema='LUMEN-CONTINUITY-CACHE-1',catalog_head=catalog['catalog_head'],
                generation=digest(catalog['catalog_head']),ready_for_selection=False,cards=[],
                handoff_count=catalog['handoff_count'],handoff_routes=catalog['entries'],
                qualification='Reference-only M1 cache. No subject projection, hook delivery or use is established.')


class HandoffCatalog:
    def __init__(self,ws,write_note,write_journal,runtime,*,registry,scope):
        self.ws=ws;self.write_note=write_note;self.write_journal=write_journal
        self.runtime=Path(runtime);self.registry=validate_registry(registry);self.scope=copy.deepcopy(scope)
        if ws.store_id!=self.registry['workspace_store_id'] or ws.path.resolve()!=Path(self.registry['workspace_path']).resolve():
            raise ValueError('WORKSPACE_IDENTITY_MISMATCH')
        if self.runtime.resolve()!=Path(self.registry['runtime_path']).resolve():raise ValueError('RUNTIME_SCOPE_MISMATCH')
        worker=self.registry.get('background_publisher',{})
        self.worker_scope=bool(worker and worker.get('session_id')==scope.get('chat_id') and worker.get('principal','').strip().casefold()==str(scope.get('principal','')).strip().casefold())
        from .continuity_membership import delivery_decision
        member_scope=bool(self.registry.get('hub_policy',{}).get('enabled') and delivery_decision(self.registry,scope.get('chat_id'))['status']=='ACTIVE')
        if (set(scope)!={'principal','chat_id'} or not isinstance(scope['principal'],str) or not scope['principal'].strip()
                or scope['chat_id'] not in self.registry['allowed_receiving_chat_ids'] and not self.worker_scope and not member_scope):raise ValueError('CALLER_SCOPE_REQUIRED')
        # Match WorkspaceDispatcher's actual principal identity, preserving author text.
        self.scope['principal']=scope['principal'].strip().casefold()
        self.runtime.mkdir(parents=True,exist_ok=True)
        (self.runtime/'operations').mkdir(exist_ok=True)

    def _checkpoint(self,phase):
        """No-op seam for crash tests after a durable boundary; never invokes inference."""

    def _path(self,operation):
        if not isinstance(operation,str) or not operation.strip() or len(operation.encode('utf-8'))>160:
            raise ValueError('Bounded stable operation ID required')
        return self.runtime/'operations'/(_sha(operation)+'.json')

    def _load(self,path):return json.loads(path.read_text(encoding='utf-8'))

    def _save(self,state,phase):
        state['phase']=phase;atomic_json(self._path(state['operation_id']),state);self._checkpoint(phase)

    def _validate_state(self,state):
        if (state.get('scope')!=self.scope or state.get('store_id')!=self.ws.store_id
                or state.get('project_id')!=self.registry['project_id']):raise ValueError('PREPARED_SCOPE_MISMATCH')
        if state.get('kind')=='MEMBERSHIP':
            with self.ws.connection():pass
            payload={k:state[k] for k in ('membership','scope','store_id','project_id','operation_id')}
            if digest(payload)!=state['prepared_sha256']:raise ValueError('PREPARED_BYTES_CHANGED')
            if state['note_request']!=self._membership_request(state['membership'],state['operation_id']):raise ValueError('FROZEN_NOTE_REQUEST_CHANGED')
            return
        # Rechecking the bound DB connection also detects replacement with another store.
        with self.ws.connection():pass
        payload={key:state[key] for key in ('handoff','source_check','scope','store_id','project_id','operation_id')}
        if digest(payload)!=state['prepared_sha256']:raise ValueError('PREPARED_BYTES_CHANGED')
        if state['note_request']!=self._note_request(state['handoff'],state['operation_id']):raise ValueError('FROZEN_NOTE_REQUEST_CHANGED')

    def _note_request(self,handoff,operation):
        return dict(operation='create',operation_id=operation+'-handoff',author=handoff['author'],note_type='design_note',
                    title='Lumen handoff — '+handoff['subject_key'],body=canonical(handoff),references=_native_refs(handoff))

    def prepare(self,handoff,source_check,operation_id):
        handoff=validate_handoff(handoff,registry=self.registry);self._path(operation_id)
        if self.worker_scope:
            from .continuity_membership import background_source_allowed
            if not background_source_allowed(self.registry,handoff['source_chat_id']):raise ValueError('WORKER_SOURCE_SCOPE')
            if any(r.get('kind')!='PUBLIC_MESSAGE' or r.get('chat_id')!=handoff['source_chat_id'] for r in all_refs(handoff)):raise ValueError('WORKER_PUBLIC_SOURCES_ONLY')
            if self.registry['background_publisher'].get('draft_mode','quote_only')=='quote_only':
                if any(handoff[k] for k in ('open_questions','next_options','action_boundaries','unresolved_conflicts')) or any(i['operation']!='add' or i['kind']!='report' or i['evidence_state']!='source_report' for i in handoff['claims']):raise ValueError('WORKER_REPORTS_ONLY')
            elif handoff['action_boundaries'] or any(i['kind'] not in ('report','interpretation','decision') or i['evidence_state']!='source_report' or i['kind']=='decision' and 'decision' not in i for i in handoff['claims']):
                # This worker interprets public reports. It never grants permission,
                # closes a boundary or promotes its reading to a verified result.
                raise ValueError('WORKER_SOURCE_REPORTS_ONLY')
        check=copy.deepcopy(source_check)
        if self.registry.get('hub_policy',{}).get('enabled'):
            from .continuity_membership import require_scope
            require_scope(self.registry,handoff['source_chat_id'],check.get('membership_basis'))
        if (check.get('schema')!='LUMEN-CONTINUITY-SOURCE-CHECK-1' or check.get('handoff_sha256')!=digest(handoff)
                or check.get('registry_sha256')!=digest(self.registry)):
            raise ValueError('SOURCE_CHECK_NOT_BOUND_TO_INPUT')
        if check.get('confirmed_turn_ids')!=handoff['coverage']['completed_turn_ids'] or check.get('pending_turn_id')!=handoff['coverage']['pending_turn_id']:
            raise ValueError('UNCONFIRMED_COMPLETED_CUT')
        accepted=check.get('accepted_refs',[]);declared=all_refs(handoff)
        if not isinstance(accepted,list) or any(ref not in declared for ref in accepted):raise ValueError('UNDECLARED_CHECKED_REFERENCE')
        for collection in COLLECTIONS:
            for item in handoff[collection]:
                supported=self.worker_scope or bool(item.get('continuation')) or (collection=='claims' and item['evidence_state']!='unresolved') or item['operation'] in ('revise','close')
                if supported and (not item['source_refs'] or any(ref not in accepted for ref in item['source_refs'])):
                    raise ValueError('CHECKED_ITEM_HAS_UNVERIFIED_SUPPORT')
        state=dict(schema='LUMEN-CONTINUITY-PREPARED-1',handoff=handoff,source_check=check,
                   scope=copy.deepcopy(self.scope),store_id=self.ws.store_id,project_id=self.registry['project_id'],operation_id=operation_id)
        state['prepared_sha256']=digest({k:v for k,v in state.items() if k!='schema'})
        state['note_request']=self._note_request(handoff,operation_id)
        with InstanceLock(self.runtime/'publication.lock'):
            path=self._path(operation_id)
            if path.exists():
                existing=self._load(path);self._validate_state(existing)
                if existing['prepared_sha256']!=state['prepared_sha256']:raise ValueError('OPERATION_ID_DIFFERENT_BYTES')
                return existing
            self._save(state,'PREPARED')
        return copy.deepcopy(state)

    def _verify_note(self,result,request):
        note=self.ws.get(result['note_id'],revision=result['revision_no'])
        expected=[{key:ref.get(key) for key in REFERENCE_FIELDS} for ref in request.get('references',[])]
        actual=[{key:ref.get(key) for key in REFERENCE_FIELDS} for ref in note.get('references',[])]
        if note['body']!=request['body'] or actual!=expected or note['content_sha256']!=result['content_sha256']:
            raise ValueError('EXACT_NOTE_READBACK_MISMATCH')
        if request.get('note_type') and note.get('note_type')!=request['note_type']:raise ValueError('NOTE_TYPE_READBACK_MISMATCH')
        return note

    def _root_state(self):
        path=self.runtime/'root.json'
        if not path.exists():return None
        state=self._load(path)
        if state.get('store_id')!=self.ws.store_id or state.get('project_id')!=self.registry['project_id']:
            raise ValueError('ROOT_SCOPE_MISMATCH')
        configured=self.registry['root_manifest_id']
        if configured and state.get('root_id')!=configured:raise ValueError('ROOT_ID_MISMATCH')
        return state

    def _ensure_root(self):
        path=self.runtime/'root.json';state=self._root_state()
        if state is None:
            if self.registry['root_manifest_id']:
                note=self.ws.get(self.registry['root_manifest_id'])
                # Configuration alone cannot bless an unexplained external manifest.
                if json.loads(note['body'])!=self._manifest(None,[],0):raise ValueError('REGISTERED_ROOT_REQUIRES_RECONCILIATION')
                state=dict(store_id=self.ws.store_id,project_id=self.registry['project_id'],root_id=note['note_id'],last_ref=_reference(self.ws,note))
            else:
                request=dict(operation='create',operation_id='continuity-root-'+digest([self.ws.store_id,self.registry['project_id']])[:32],
                             author='Reviewer',note_type='design_note',title='Lumen continuity catalog root',
                             body=canonical(self._manifest(None,[],0)),references=[])
                state=dict(store_id=self.ws.store_id,project_id=self.registry['project_id'],root_id=None,last_ref=None,
                           bootstrap_request=request,bootstrap_scope=copy.deepcopy(self.scope))
            atomic_json(path,state)
        if state['root_id'] is None:
            if state['bootstrap_scope']!=self.scope:raise ValueError('RECOVER_ROOT_WITH_ORIGINAL_CALLER')
            result=self.write_note(state['bootstrap_request']);note=self._verify_note(result,state['bootstrap_request'])
            state.update(root_id=note['note_id'],last_ref=_reference(self.ws,note));atomic_json(path,state)
        return self._read_root()

    def _read_root(self):
        state=self._root_state()
        if not state or not state.get('root_id'):return None,None
        note=self.ws.get(state['root_id']);ref=_reference(self.ws,note)
        if ref!=state['last_ref']:
            pending=state.get('authorized_next')
            if (not pending or note['revision_no']!=state['last_ref']['revision']+1
                    or pending['request']['expected_revision']!=state['last_ref']['revision']
                    or note['body']!=pending['request']['body']):raise ValueError('EXTERNAL_MANIFEST_CONFLICT')
            # Equivalent bytes are insufficient: only the dispatcher's immutable
            # receipt establishes this exact request/caller committed the revision.
            with self.ws.connection() as db:
                operation=db.execute('SELECT request,result FROM workspace_controller_operation WHERE operation_id=?',
                                     (pending['request']['operation_id'],)).fetchone()
            expected=canonical(dict(tool='workspace_note',arguments=pending['request'],context=pending['scope']))
            if operation is None or operation['request']!=expected:raise ValueError('EXTERNAL_MANIFEST_CUSTODY_CONFLICT')
            result=json.loads(operation['result'])
            if _reference(self.ws,result)!=ref:raise ValueError('EXTERNAL_MANIFEST_CUSTODY_RESULT_CONFLICT')
            self._verify_note(result,pending['request'])
            state['last_ref']=ref;atomic_json(self.runtime/'root.json',state)
        manifest=json.loads(note['body'])
        if set(manifest)-{'schema','project_id','store_id','catalog_head','entries_sha256','handoff_count','membership_count','membership_entries_sha256'} or manifest['schema']!='LUMEN-CONTINUITY-MANIFEST-1' or manifest['project_id']!=self.registry['project_id'] or manifest['store_id']!=self.ws.store_id:
            raise ValueError('MANIFEST_SCOPE_MISMATCH')
        return note,manifest

    def _manifest(self,head,entries,count,memberships=None):
        value=dict(schema='LUMEN-CONTINUITY-MANIFEST-1',project_id=self.registry['project_id'],store_id=self.ws.store_id,
                   catalog_head=head,entries_sha256=digest(entries),handoff_count=count)
        if memberships:value.update(membership_count=len(memberships),membership_entries_sha256=digest(memberships))
        return value

    def _membership_request(self,event,operation):
        return dict(operation='create',operation_id=operation+'-membership',author=event['author'],note_type='design_note',
                    title='Lumen operational membership — '+event['chat_id'],body=canonical(event),references=[])

    def publish_membership(self,event,operation_id,compile_cache):
        from .continuity_membership import validate_event
        owner=self.registry.get('hub_policy',{}).get('membership_owner',{})
        owner=dict(owner)
        if 'principal' in owner:owner['principal']=owner['principal'].strip().casefold()
        if self.scope!=owner:raise ValueError('MEMBERSHIP_OWNER_REQUIRED')
        event=validate_event(event,self.registry)
        state=dict(schema='LUMEN-CONTINUITY-PREPARED-1',kind='MEMBERSHIP',membership=event,scope=copy.deepcopy(self.scope),
                   store_id=self.ws.store_id,project_id=self.registry['project_id'],operation_id=operation_id)
        state['prepared_sha256']=digest({k:state[k] for k in ('membership','scope','store_id','project_id','operation_id')})
        state['note_request']=self._membership_request(event,operation_id)
        with InstanceLock(self.runtime/'publication.lock'):
            path=self._path(operation_id)
            if path.exists():
                old=self._load(path);self._validate_state(old)
                if old['prepared_sha256']!=state['prepared_sha256']:raise ValueError('OPERATION_ID_DIFFERENT_BYTES')
                state=old
            else:self._save(state,'PREPARED')
            if state.get('phase')!='PUBLISHED':
                from .continuity_membership import ticket_path
                atomic_json(ticket_path(self.registry,event['chat_id']).with_name('pending-operation.json'),
                            {'operation_id':operation_id,'prepared_sha256':state['prepared_sha256']})
        return self.publish(state,compile_cache)

    def _membership_lineage(self,event,catalog):
        rows=[e for e in catalog.get('membership_entries',[]) if e['member_key']==event['member_key']]
        previous=rows[-1] if rows else None
        if event['operation']=='join' or previous is None and event['operation'] in ('opt_out','suspend'):
            if previous or event['member_epoch']!=1 or event['previous_event_ref'] is not None:raise ValueError('MEMBERSHIP_JOIN_LINEAGE')
        elif not previous or event['previous_event_ref']!=previous['membership_ref'] or event['member_epoch']!=previous['member_epoch']+1:
            raise ValueError('MEMBERSHIP_TRANSITION_LINEAGE')

    def _catalog(self):
        note,manifest=self._read_root()
        if note is None:return dict(catalog_head=None,entries=[],handoff_count=0,manifest_ref=None,project_id=self.registry['project_id'],store_id=self.ws.store_id)
        cursor=manifest['catalog_head'];seen=set();entries=[];commits=[];memberships=[]
        while cursor:
            if cursor['entry_id'] in seen or len(seen)>=100000:raise ValueError('CATALOG_CYCLE_OR_BOUND')
            seen.add(cursor['entry_id']);record=self.write_journal(dict(operation='get',entry_id=cursor['entry_id']))
            body=record.get('body','')
            if _sha(body)!=cursor['body_sha256']:raise ValueError('CATALOG_READBACK_DIGEST')
            commit=json.loads(body)
            if (commit.get('schema') not in ('LUMEN-CONTINUITY-COMMIT-1','LUMEN-HUB-MEMBERSHIP-COMMIT-1') or commit.get('project_id')!=self.registry['project_id']
                    or commit.get('store_id')!=self.ws.store_id):raise ValueError('CATALOG_SCOPE_MISMATCH')
            if commit['schema']=='LUMEN-HUB-MEMBERSHIP-COMMIT-1':
                memberships.append({k:commit[k] for k in ('member_key','member_epoch','event_id','membership_ref','operation_id')})
            else:entries.append({key:commit[key] for key in ('handoff_id','subject_key','handoff_ref','operation_id')})
            commits.append({'catalog_ref':copy.deepcopy(cursor),'operation_id':commit['operation_id'],
                            'source_check':copy.deepcopy(commit.get('source_check'))})
            cursor=commit['previous']
        entries.reverse();commits.reverse();memberships.reverse()
        if len(memberships)!=manifest.get('membership_count',0) or memberships and digest(memberships)!=manifest.get('membership_entries_sha256'):raise ValueError('MEMBERSHIP_MANIFEST_MISMATCH')
        if len(entries)!=manifest['handoff_count'] or digest(entries)!=manifest['entries_sha256']:
            raise ValueError('CATALOG_MANIFEST_MISMATCH')
        if len({e['handoff_id'] for e in entries})!=len(entries):raise ValueError('DUPLICATE_HANDOFF_ID')
        return dict(catalog_head=manifest['catalog_head'],entries=entries,handoff_count=len(entries),
                    commits=commits,membership_entries=memberships,manifest_ref=_reference(self.ws,note),project_id=self.registry['project_id'],store_id=self.ws.store_id)

    def catalog(self):
        with InstanceLock(self.runtime/'publication.lock'):return self._catalog()

    def materialize(self,catalog):
        """Read exact committed note revisions for an explicit compiler invocation.

        Callers supply a verified catalog snapshot. This performs no source scan or
        mutation. Old commits may use their bound owned prepared receipt; a missing
        legacy receipt stays UNKNOWN rather than reconstructing evidence of review.
        """
        result=copy.deepcopy(catalog);envelopes=[]
        commits={c['operation_id']:c for c in catalog.get('commits',[])}
        for entry in catalog['entries']:
            ref=entry['handoff_ref']
            if ref['store_id']!=self.ws.store_id:raise ValueError('HANDOFF_STORE_SCOPE')
            note=self.ws.get(ref['object_id'],revision=ref['revision'])
            if _reference(self.ws,note)!=ref:raise ValueError('HANDOFF_MATERIALIZATION_DIGEST')
            h=validate_handoff(json.loads(note['body']),registry=self.registry)
            if h['handoff_id']!=entry['handoff_id'] or h['subject_key']!=entry['subject_key']:
                raise ValueError('HANDOFF_CATALOG_IDENTITY_MISMATCH')
            self._verify_note(note,self._note_request(h,entry['operation_id']))
            checked=commits.get(entry['operation_id'],{}).get('source_check');origin='CATALOG_COMMIT'
            if checked is None:
                origin='UNAVAILABLE';path=self._path(entry['operation_id'])
                if path.exists():
                    state=self._load(path)
                    payload={key:state[key] for key in ('handoff','source_check','scope','store_id','project_id','operation_id')}
                    if (digest(payload)!=state.get('prepared_sha256') or state.get('handoff_ref')!=ref
                            or state['handoff']!=h or state['store_id']!=self.ws.store_id
                            or state['project_id']!=self.registry['project_id']):raise ValueError('LEGACY_SOURCE_RECEIPT_BINDING_MISMATCH')
                    checked=state['source_check'];origin='OWNED_PREPARED_OPERATION'
            if checked is not None and checked.get('handoff_sha256')!=digest(h):raise ValueError('COMMITTED_SOURCE_RECEIPT_MISMATCH')
            envelopes.append({'handoff':h,'handoff_ref':copy.deepcopy(ref),'source_check':copy.deepcopy(checked),
                              'source_check_origin':origin})
        # Source coverage also follows committed handoffs from dynamic members.
        # This summary inventory grants no receiver or acquisition permission.
        covered_chats=copy.deepcopy(self.registry['allowed_receiving_chat_ids'])
        if self.registry.get('background_publisher',{}).get('source_mode')=='eligible_members':
            covered_chats=list(dict.fromkeys([*covered_chats,*(e['handoff']['source_chat_id'] for e in envelopes)]))
        result.update(handoffs=envelopes,allowed_chat_ids=covered_chats)
        return result

    def _lineage(self,state,catalog):
        handoff=state['handoff']
        if any(e['handoff_id']==handoff['handoff_id'] for e in catalog['entries']):raise ValueError('HANDOFF_ID_ALREADY_COMMITTED')
        committed={canonical(e['handoff_ref']):e for e in catalog['entries']}
        for collection in COLLECTIONS:
            for item in handoff[collection]:
                prior=item['previous_ref']
                if not prior:continue
                entry=committed.get(canonical(prior['note_ref']))
                if not entry or entry['subject_key']!=handoff['subject_key']:raise ValueError('PREVIOUS_ITEM_NOT_IN_COMMITTED_SUBJECT')
                ref=entry['handoff_ref'];note=self.ws.get(ref['object_id'],revision=ref['revision'])
                if note['content_sha256']!=ref['content_sha256']:raise ValueError('PREVIOUS_NOTE_DIGEST')
                previous=validate_handoff(json.loads(note['body']))
                old=next((old for old in previous[collection] if old['item_id']==prior['item_id']),None)
                if old is None:raise ValueError('PREVIOUS_ITEM_NOT_FOUND')
                from .conditional_continuity import check_revision
                check_revision(item,old)
                if 'decision' in item or 'decision' in old:
                    from .decision_continuity import check_lineage
                    parent=copy.deepcopy(old);parent['item_ref']=copy.deepcopy(prior)
                    nodes={(canonical(prior['note_ref']),prior['item_id']):parent}
                    root=item.get('decision',{}).get('proposal_ref')
                    if root:
                        root_entry=committed.get(canonical(root['note_ref']))
                        if not root_entry or root_entry['subject_key']!=handoff['subject_key']:raise ValueError('DECISION_ROOT_NOT_COMMITTED')
                        root_note=self.ws.get(root['note_ref']['object_id'],revision=root['note_ref']['revision'])
                        if root_note['content_sha256']!=root['note_ref']['content_sha256']:raise ValueError('DECISION_ROOT_NOTE_DIGEST')
                        root_handoff=validate_handoff(json.loads(root_note['body']))
                        root_item=next((i for i in root_handoff['claims'] if i['item_id']==root['item_id']),None)
                        if root_item:nodes[(canonical(root['note_ref']),root['item_id'])]={**root_item,'item_ref':copy.deepcopy(root)}
                    check_lineage(item,nodes,canonical)

    def _reservation(self,state,catalog):
        path=self.runtime/'reservation.json'
        if path.exists():
            reserved=self._load(path)
            if reserved.get('operation_id')!=state['operation_id']:
                # A manifest may have committed immediately before its owner crashed.
                if any(e['operation_id']==reserved.get('operation_id') for e in catalog['entries']+catalog.get('membership_entries',[])):path.unlink()
                else:raise ValueError('RECOVER_RESERVED_OPERATION: '+str(reserved.get('operation_id')))

    def _cache(self,catalog,compile_cache):
        value=compile_cache(copy.deepcopy(catalog))
        projected=isinstance(value,dict) and value.get('compiler')=='M2'
        expected_generation=digest({k:v for k,v in value.items() if k!='generation'}) if projected else digest(catalog['catalog_head'])
        subject_count=value.get('active_subject_count') if projected else len({e['subject_key'] for e in catalog['entries']})
        if (not isinstance(value,dict) or value.get('catalog_head')!=catalog['catalog_head']
                or value.get('generation')!=expected_generation
                or len((json.dumps(value,ensure_ascii=False,indent=2,allow_nan=False)+'\n').encode('utf-8'))>self.registry['limits'].get('cache_utf8_bytes',524288)
                or type(subject_count) is not int or subject_count>self.registry['limits'].get('cache_active_subject_heads',128)):
            raise ValueError('INVALID_OR_OVERSIZED_CACHE_KEEP_PREVIOUS')
        from .continuity_projection import persist_details
        persist_details(self.runtime,value)
        atomic_json(self.runtime/'cache.json',value)
        if self._load(self.runtime/'cache.json')!=value:raise ValueError('CACHE_READBACK_MISMATCH')
        return value

    def publish(self,prepared,compile_cache):
        operation=prepared['operation_id'];member=prepared.get('kind')=='MEMBERSHIP'
        ref_key='membership_ref' if member else 'handoff_ref'
        entry_keys=('member_key','member_epoch','event_id','membership_ref','operation_id') if member else ('handoff_id','subject_key','handoff_ref','operation_id')
        with InstanceLock(self.runtime/'publication.lock'):
            state=self._load(self._path(operation));self._validate_state(state)
            if state['prepared_sha256']!=prepared['prepared_sha256']:raise ValueError('PREPARED_ARGUMENT_MISMATCH')
            if not member:
                from .continuity_membership import require_scope
                require_scope(self.registry,state['handoff']['source_chat_id'],state['source_check'].get('membership_basis'))
            self._ensure_root();catalog=self._catalog();self._reservation(state,catalog)
            if ref_key not in state:
                result=self.write_note(state['note_request']);note=self._verify_note(result,state['note_request'])
                state[ref_key]=_reference(self.ws,note);self._save(state,'NOTE_SAVED')
            else:
                ref=state[ref_key];note=self.ws.get(ref['object_id'],revision=ref['revision'])
                if _reference(self.ws,note)!=ref:raise ValueError('HANDOFF_DIGEST_CHANGED')
                self._verify_note(note,state['note_request'])
            entry=next((e for e in catalog['entries']+catalog.get('membership_entries',[]) if e['operation_id']==operation),None)
            if entry:
                if entry[ref_key]!=state[ref_key]:raise ValueError('COMMITTED_OPERATION_MISMATCH')
                if 'committed_head' not in state:raise ValueError('COMMITTED_HEAD_RECONCILIATION_REQUIRED')
            else:
                if 'catalog_request' not in state:
                    if member:
                        self._membership_lineage(state['membership'],catalog)
                        entry={k:state['membership'][k] for k in ('member_key','member_epoch','event_id')}
                        entry.update(membership_ref=state[ref_key],operation_id=operation)
                    else:
                        self._lineage(state,catalog)
                        entry=dict(handoff_id=state['handoff']['handoff_id'],subject_key=state['handoff']['subject_key'],**{ref_key:state[ref_key]},operation_id=operation)
                    commit=dict(schema='LUMEN-HUB-MEMBERSHIP-COMMIT-1' if member else 'LUMEN-CONTINUITY-COMMIT-1',project_id=self.registry['project_id'],store_id=self.ws.store_id,
                                previous=catalog['catalog_head'],source_check=copy.deepcopy(state.get('source_check')),**entry)
                    state['base_membership_entries']=catalog.get('membership_entries',[])
                    state['catalog_request']=dict(operation='append',operation_id=operation+'-catalog',author=(state['membership'] if member else state['handoff'])['author'],
                                                  title='Lumen continuity catalog commit',body=canonical(commit))
                    state['base_manifest_ref']=catalog['manifest_ref'];state['base_entries']=catalog['entries']
                    atomic_json(self.runtime/'reservation.json',{'operation_id':operation,'scope':self.scope})
                    self._save(state,'CATALOG_CAPTURED')
                elif state['base_manifest_ref']!=catalog['manifest_ref']:
                    raise ValueError('CAPTURED_MANIFEST_CONFLICT_REQUIRES_RECONCILIATION')
                result=self.write_journal(state['catalog_request'])
                journal=self.write_journal(dict(operation='get',entry_id=result['entry_id']))
                if journal.get('body')!=state['catalog_request']['body']:raise ValueError('EXACT_CATALOG_READBACK_MISMATCH')
                head=dict(entry_id=result['entry_id'],body_sha256=_sha(journal['body']))
                if state.get('committed_head',head)!=head:raise ValueError('FROZEN_CATALOG_RESULT_CHANGED')
                state['committed_head']=head;self._save(state,'CATALOG_SAVED')
                if 'manifest_request' not in state:
                    commit=json.loads(state['catalog_request']['body']);entries=state['base_entries']+([] if member else [{key:commit[key] for key in entry_keys}])
                    memberships=state.get('base_membership_entries',[])+([{key:commit[key] for key in entry_keys}] if member else [])
                    state['manifest_request']=dict(operation='update',operation_id=operation+'-manifest',author=(state['membership'] if member else state['handoff'])['author'],
                        identifier=state['base_manifest_ref']['object_id'],expected_revision=state['base_manifest_ref']['revision'],
                        body=canonical(self._manifest(head,entries,len(entries),memberships)),references=[])
                    self._save(state,'MANIFEST_CAPTURED')
                root=self._root_state();root['authorized_next']={'operation_id':operation,'scope':state['scope'],'request':state['manifest_request']}
                atomic_json(self.runtime/'root.json',root)
                if member and state['membership']['state']!='ACTIVE':
                    from .continuity_membership import write_ticket
                    write_ticket(self.registry,state['membership'],state[ref_key],pending=True)
                result=self.write_note(state['manifest_request']);manifest_note=self._verify_note(result,state['manifest_request'])
                state['manifest_ref']=_reference(self.ws,manifest_note)
                root['last_ref']=state['manifest_ref'];atomic_json(self.runtime/'root.json',root)
                self._save(state,'MANIFEST_SAVED')
                catalog=self._catalog()
            if member:
                self._checkpoint('MEMBERSHIP_COMMITTED')
                from .continuity_membership import write_ticket
                write_ticket(self.registry,state['membership'],state[ref_key])
            # Always compile the latest committed head, even when recovering an older operation.
            cache=self._cache(catalog,compile_cache);self._save(state,'CACHE_SAVED')
            receipt=dict(operation_id=operation,phase='PUBLISHED',**{ref_key:state[ref_key]},committed_head=state['committed_head'],
                         visible_head=catalog['catalog_head'],cache_generation=cache['generation'],
                         source_cut={k:copy.deepcopy(v) for k,v in state.get('source_check',{}).items() if k in ('confirmed_turn_ids','pending_turn_id','gaps','membership_basis')})
            state['receipt']=receipt;self._save(state,'PUBLISHED')
            if member:
                from .continuity_membership import ticket_path
                pending=ticket_path(self.registry,state['membership']['chat_id']).with_name('pending-operation.json')
                if pending.exists() and self._load(pending).get('operation_id')==operation:pending.unlink()
            reservation=self.runtime/'reservation.json'
            if reservation.exists() and self._load(reservation)['operation_id']==operation:reservation.unlink()
            return copy.deepcopy(receipt)

    def recover(self,operation_id,compile_cache):
        return self.publish(self._load(self._path(operation_id)),compile_cache)

    def rebuild_cache(self,compile_cache=reference_cache):
        with InstanceLock(self.runtime/'publication.lock'):
            catalog=self._catalog();cache=self._cache(catalog,compile_cache)
            return {'phase':'CACHE_REBUILT','visible_head':catalog['catalog_head'],'cache_generation':cache['generation']}

    def status(self):
        with InstanceLock(self.runtime/'publication.lock'):
            catalog=self._catalog();cache=self.runtime/'cache.json'
            ready=False
            if cache.exists() and cache.stat().st_size<=524288:
                try:
                    value=self._load(cache)
                    ready=(value.get('compiler')=='M2' and value.get('ready_for_selection') is True and value.get('catalog_head')==catalog['catalog_head']
                           and value.get('generation')==digest({k:v for k,v in value.items() if k!='generation'}))
                except (ValueError,TypeError):pass
            return dict(phase='STATUS',catalog_head=catalog['catalog_head'],handoff_count=catalog['handoff_count'],
                        root_manifest_id=catalog['manifest_ref']['object_id'] if catalog['manifest_ref'] else None,
                        cache_exists=cache.exists(),ready_for_selection=ready,
                        operations=[{key:self._load(p).get(key) for key in ('operation_id','phase','scope')}
                                    for p in sorted((self.runtime/'operations').glob('*.json'))])

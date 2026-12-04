"""Bounded, non-authoritative continuity deltas. Validation never edits source identities."""
import copy
import hashlib
import json
import re
from collections.abc import Mapping
from datetime import datetime,timezone
from pathlib import Path

HANDOFF_SCHEMA='LUMEN-CONTINUITY-HANDOFF-1'
REGISTRY_SCHEMA='LUMEN-CONTINUITY-REGISTRY-1'
HANDOFF_HELPER_MS_MAX=1000
COLLECTIONS=('claims','open_questions','next_options','action_boundaries','unresolved_conflicts')
KINDS={'report','decision','interpretation','question','check_result','action_boundary'}
EVIDENCE={'source_report','exact_passage','artifact_observation','check_receipt','unresolved'}


def canonical(value):
    return json.dumps(value,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False)


def digest(value):
    return hashlib.sha256(canonical(value).encode('utf-8')).hexdigest()


def _text(value,name,limit=256):
    if not isinstance(value,str) or not value.strip() or len(value.encode('utf-8'))>limit:
        raise ValueError('Invalid '+name)
    return value


def _shape(value,required,optional=()):
    if not isinstance(value,Mapping) or set(value)-set(required)-set(optional) or set(required)-set(value):
        raise ValueError('Unexpected or missing contract fields')


def _list(value,name,limit):
    if not isinstance(value,list) or len(value)>limit:raise ValueError('Invalid '+name)
    return value


def all_refs(handoff):
    refs=list(handoff['coverage']['source_windows'])
    for collection in COLLECTIONS:
        for item in handoff[collection]:
            refs.extend(item['source_refs'])
    return list({canonical(ref):ref for ref in refs}.values())


def _ref(ref):
    if not isinstance(ref,dict) or not ref or len(canonical(ref).encode('utf-8'))>4000:
        raise ValueError('Invalid source reference')
    _text(ref.get('kind'),'source kind',80)
    if any(k in ref for k in ('authority','grants_permission','verified')):
        raise ValueError('Source reference cannot grant authority')
    if ref['kind']=='NOTE':
        for key in ('store_id','object_id','content_sha256'):_text(ref.get(key),key)
        if type(ref.get('revision')) is not int or ref['revision']<1:raise ValueError('Exact NOTE revision required')
    return ref


def validate_handoff(value,*,registry=None):
    """Validate shape; optional registry checks declared host/chat/path bindings only."""
    fields=('schema','handoff_id','project_id','subject_key','author','created_at','source_chat_id',
            'source_host_id','summary','coverage','related_subjects',*COLLECTIONS)
    _shape(value,fields,('note_type',))
    if value['schema']!=HANDOFF_SCHEMA or value.get('note_type','design_note')!='design_note':
        raise ValueError('Only continuity design_note bodies are supported')
    for name in ('handoff_id','project_id','subject_key','author','source_chat_id','source_host_id'):
        _text(value[name],name)
    try:
        instant=datetime.fromisoformat(value['created_at'].replace('Z','+00:00'))
        if instant.utcoffset() is None:raise ValueError('Timezone required')
    except (ValueError,TypeError,AttributeError) as exc:raise ValueError('Invalid created_at') from exc
    _text(value['summary'],'summary',1000)
    for subject in _list(value['related_subjects'],'related subjects',16):_text(subject,'related subject')
    coverage=value['coverage']
    _shape(coverage,('completed_turn_ids','through_turn_id','source_windows','gaps','pending_turn_id','producer_review_claim'))
    turns=_list(coverage['completed_turn_ids'],'completed turns',128)
    for ident in turns:_text(ident,'turn ID')
    if len(set(turns))!=len(turns):raise ValueError('Duplicate completed turn')
    if coverage['through_turn_id']!=(turns[-1] if turns else None):raise ValueError('Cut must name final declared completed turn')
    if coverage['pending_turn_id'] is not None:
        _text(coverage['pending_turn_id'],'pending turn')
        if coverage['pending_turn_id'] in turns:raise ValueError('Pending turn cannot be completed')
    for ref in _list(coverage['source_windows'],'source windows',16):_ref(ref)
    for gap in _list(coverage['gaps'],'gaps',128):
        if not isinstance(gap,(dict,str)) or not gap:raise ValueError('Invalid source gap')
    _text(coverage['producer_review_claim'],'attributed review claim',1000)
    ids=set()
    for collection in COLLECTIONS:
        for item in _list(value[collection],collection,8):
            _shape(item,('item_id','operation','previous_ref','statement','source_refs'),
                   ('kind','evidence_state','reason','authorization_ref','decision','continuation'))
            _text(item['item_id'],'item ID')
            if item['item_id'] in ids:raise ValueError('Duplicate stable item ID')
            ids.add(item['item_id']);_text(item['statement'],'item statement',4000)
            operation=item['operation']
            if operation not in ('add','revise','close'):raise ValueError('Invalid lifecycle operation')
            if collection=='claims' and (not isinstance(item.get('kind'),str) or not isinstance(item.get('evidence_state'),str)
                                         or item['kind'] not in KINDS or item['evidence_state'] not in EVIDENCE):
                raise ValueError('Claims require a kind and evidence state')
            for ref in _list(item['source_refs'],'item sources',16):_ref(ref)
            from .decision_continuity import validate as validate_decision
            validate_decision(item,collection)
            from .conditional_continuity import validate as validate_continuation
            validate_continuation(item,collection)
            if operation=='add':
                if item['previous_ref'] is not None:raise ValueError('Add cannot replace an existing item')
            else:
                prior=item['previous_ref'];_shape(prior,('note_ref','item_id'))
                _ref(prior['note_ref'])
                if prior['note_ref']['kind']!='NOTE' or prior['item_id']!=item['item_id']:
                    raise ValueError('Exact previous note and same stable item required')
                _text(item.get('reason'),'revision/closure reason',1000)
                if not item['source_refs']:raise ValueError('Revision/closure requires support')
                if collection=='action_boundaries' and operation=='close':
                    ref=item.get('authorization_ref')
                    if ref not in item['source_refs'] or ref.get('kind')!='PUBLIC_MESSAGE' or ref.get('role')!='user':
                        raise ValueError('Boundary closure requires the attributed user direction')
    refs=all_refs(value)
    if len(refs)>16:raise ValueError('Too many distinct source references')
    if len(canonical(value).encode('utf-8'))>16384:raise ValueError('Handoff exceeds UTF-8 bound')
    if registry is not None:
        reg=validate_registry(registry);chat=value['source_chat_id']
        from .continuity_membership import registered_source
        bound=registered_source(reg,chat)
        if value['project_id']!=reg['project_id'] or value['source_host_id']!=reg['source_host_id']:
            raise ValueError('Foreign project/chat/host')
        for ref in refs:
            if ref.get('kind')=='PUBLIC_MESSAGE':
                if ref.get('chat_id')!=chat:raise ValueError('Foreign source chat')
                if ref.get('transcript_path')!=bound['transcript_path']:raise ValueError('Unregistered source path')
        limits=reg['limits']
        if (len(canonical(value).encode('utf-8'))>limits.get('handoff_utf8_bytes',16384)
                or len(value['summary'].encode('utf-8'))>limits.get('handoff_summary_utf8_bytes',1000)
                or len(value['claims'])>limits.get('handoff_claims',8)
                or len(value['open_questions'])>limits.get('handoff_open_questions',8)
                or len(refs)>limits.get('handoff_source_refs',16)):raise ValueError('Registered handoff limit exceeded')
    return copy.deepcopy(dict(value))


def validate_association_sources(value,registry):
    _shape(value,('schema','enabled','sources'))
    if value['schema']!='LUMEN-ASSOCIATION-SOURCES-1' or type(value['enabled']) is not bool:raise ValueError('SHARED_SOURCE_SCHEMA')
    _list(value['sources'],'association sources',8);seen=set();manifests=set()
    for source in value['sources']:
        _shape(source,('source_id','store_id','owning_chat_id','manifest_note_id','index_path','map_note_id','writer_principal'))
        for key in source:_text(source[key],key,4000 if key=='index_path' else 256)
        if source['store_id']!=registry['workspace_store_id']:raise ValueError('SHARED_SOURCE_FOREIGN_STORE')
        if source['source_id'] in seen or source['manifest_note_id'] in manifests:raise ValueError('SHARED_SOURCE_DUPLICATE')
        seen.add(source['source_id']);manifests.add(source['manifest_note_id'])
        path=Path(source['index_path']);root=Path(registry['live_root']).resolve()
        if not path.is_absolute() or not path.resolve().is_relative_to(root) or path.is_symlink():raise ValueError('SHARED_SOURCE_INDEX_SCOPE')
    return copy.deepcopy(value)

def handoff_helper_ms(registry):
    limits=registry.get('limits')
    if not isinstance(limits,dict):raise ValueError('Registry objects required')
    limit=limits.get('handoff_helper_ms',HANDOFF_HELPER_MS_MAX)
    if type(limit) is not int or not 0<limit<=HANDOFF_HELPER_MS_MAX:
        raise ValueError('Invalid registry limit')
    return limit


def validate_registry(value):
    required=('schema','enabled','project_id','live_root','implementation_root','source_host_id','workspace_path',
              'workspace_store_id','runtime_path','root_manifest_id','allowed_receiving_chat_ids','background_drafts',
              'source_chats','projects','limits','source_policy')
    optional=('implementation_baseline','implementation_baseline_kind','checkpoint','watcher_state_path','registered_artifact_receipts','acceptance_scope','source_epoch_manifest','background_publisher','local_rollout','hub_policy','association_sources')
    _shape(value,required,optional)
    if value['schema']!=REGISTRY_SCHEMA or type(value['enabled']) is not bool or type(value['background_drafts']) is not bool:
        raise ValueError('Invalid registry schema or background inference policy')
    for key in ('project_id','source_host_id','workspace_store_id'):_text(value[key],key)
    for key in ('live_root','implementation_root','workspace_path','runtime_path'):
        _text(value[key],key,4000)
        if not Path(value[key]).is_absolute():raise ValueError('Absolute registered path required')
    if 'hub_policy' in value:
        from .continuity_membership import validate_policy
        validate_policy(value['hub_policy'],value)
    if 'association_sources' in value:
        validate_association_sources(value['association_sources'],value)
    root=Path(value['live_root'])
    if 'source_epoch_manifest' in value:
        manifest=value['source_epoch_manifest'];_shape(manifest,('path','note_ref'))
        _text(manifest['path'],'source epoch manifest path',4000)
        path=Path(manifest['path'])
        if not path.is_absolute() or not path.resolve().is_relative_to(root.resolve()):raise ValueError('Epoch manifest outside owned root')
        ref=_ref(manifest['note_ref'])
        if ref['kind']!='NOTE' or ref.get('store_id')!=value['workspace_store_id']:raise ValueError('Epoch manifest must name an owned exact Workspace note')
    for key in ('workspace_path','runtime_path'):
        if not Path(value[key]).resolve().is_relative_to(root.resolve()):raise ValueError('Owned path outside live root')
    if value['root_manifest_id'] is not None:_text(value['root_manifest_id'],'root manifest ID')
    rollout=value.get('local_rollout');registered=[]
    if rollout is not None:
        _shape(rollout,('schema','initial_receiving_chat_ids','registered_chat_ids','active_chat_ids','authorization','baselines'))
        if rollout['schema']!='LUMEN-CONTINUITY-LOCAL-ROLLOUT-1':raise ValueError('Invalid rollout schema')
        _text(rollout['authorization'],'rollout authorization',2000)
        initial=_list(rollout['initial_receiving_chat_ids'],'initial chats',2)
        registered=_list(rollout['registered_chat_ids'],'registered chats',2)
        active=_list(rollout['active_chat_ids'],'active rollout chats',2)
        for chat in initial+registered+active:_text(chat,'rollout chat ID')
        if len(initial)!=2 or len(set(initial))!=2 or not 1<=len(registered)<=2 or len(set(registered))!=len(registered) or set(initial)&set(registered):raise ValueError('Invalid bounded rollout')
        if len(set(active))!=len(active) or set(active)-set(registered):raise ValueError('Active rollout outside registration')
        if not isinstance(rollout['baselines'],dict) or set(rollout['baselines'])!=set(registered):raise ValueError('Every registered chat requires baseline')
        if value['allowed_receiving_chat_ids']!=initial+[c for c in registered if c in active]:raise ValueError('Receiver/rollout mismatch')
    chats=_list(value['allowed_receiving_chat_ids'],'allowed chats',4 if rollout else 2)
    for chat in chats:_text(chat,'chat ID')
    if rollout is None and (len(chats)!=2 or len(set(chats))!=2):raise ValueError('Exactly two distinct initial chats required')
    source_ids=set(initial+registered) if rollout else set(chats)
    if not isinstance(value['source_chats'],dict) or set(value['source_chats'])!=source_ids:raise ValueError('Unregistered source chat')
    publisher=value.get('background_publisher')
    if value['background_drafts'] and publisher is None:raise ValueError('Background publisher binding required')
    if publisher is not None:
        _shape(publisher,('principal','session_id','source_chat_ids'),('source_mode','draft_mode'))
        if publisher.get('draft_mode','quote_only') not in ('quote_only','source_lifecycle_v1'):raise ValueError('Background draft mode')
        if publisher.get('source_mode','explicit') not in ('explicit','eligible_members'):raise ValueError('Background source mode')
        if publisher.get('source_mode')=='eligible_members' and not value.get('hub_policy',{}).get('enabled'):raise ValueError('Background membership policy required')
        for key in ('principal','session_id'):_text(publisher[key],key)
        if publisher['session_id'] in source_ids:raise ValueError('Worker session must not impersonate a chat')
        scoped=_list(publisher['source_chat_ids'],'background source chats',2)
        if not scoped or len(set(scoped))!=len(scoped) or set(scoped)-set(initial if rollout else chats):raise ValueError('Background publisher source scope')
    paths=set()
    for chat,source in value['source_chats'].items():
        _shape(source,('source_host_id','transcript_path','cwd','session_metadata_sha256'),
               ('watcher_enrolled_at','watcher_confirmed_cut_at_C0','pending_snapshot','reviewed_cut','published_cut','delivered_cut'))
        for key in ('source_host_id','transcript_path','cwd'):_text(source[key],key,4000)
        if source.get('source_host_id')!=value['source_host_id'] or Path(source['cwd']).resolve()!=root.resolve():
            raise ValueError('Source host/root mismatch')
        path=Path(source['transcript_path'])
        if not path.is_absolute() or str(path.resolve()) in paths:raise ValueError('Source path must be absolute and unique')
        paths.add(str(path.resolve()))
        if not isinstance(source['session_metadata_sha256'],str) or not re.fullmatch('[0-9a-f]{64}',source['session_metadata_sha256']):raise ValueError('Session metadata digest required')
    for chat in registered:
        baseline=rollout['baselines'][chat]
        _shape(baseline,('chat_id','session_metadata_sha256','completed_turn_id','captured_at','prior_work'))
        if baseline['chat_id']!=chat or baseline['session_metadata_sha256']!=value['source_chats'][chat]['session_metadata_sha256'] or baseline['prior_work']!='BASELINED_NOT_REVIEWED':raise ValueError('Baseline identity mismatch')
        _text(baseline['completed_turn_id'],'baseline cut')
        if datetime.fromisoformat(baseline['captured_at'].replace('Z','+00:00')).tzinfo is None:raise ValueError('Baseline timezone required')
    if not isinstance(value['projects'],dict):raise ValueError('Project scope object required')
    for project,p in value['projects'].items():
        _text(project,'project key');_shape(p,('chat_ids',))
        scoped=_list(p['chat_ids'],'project chat IDs',4 if rollout else 2)
        for chat in scoped:_text(chat,'project chat ID')
        if set(scoped)-source_ids:raise ValueError('Project scope outside registered chats')
    if not isinstance(value['limits'],dict) or not isinstance(value['source_policy'],dict):raise ValueError('Registry objects required')
    caps={'handoff_utf8_bytes':16384,'handoff_claims':8,'handoff_source_refs':16,'handoff_open_questions':8,
          'handoff_summary_utf8_bytes':1000,'cache_utf8_bytes':524288,'cache_active_subject_heads':128,
          'selected_cards':3,'individual_card_utf8_bytes':1800,'selected_packet_utf8_bytes_including_envelope':6144,
          'handoff_helper_ms':HANDOFF_HELPER_MS_MAX,'optional_hook_work_ms':4000,'outer_hook_timeout_ms':5000}
    for key,limit in value['limits'].items():
        if key not in caps or type(limit) is not int or not 0<limit<=caps[key]:raise ValueError('Invalid registry limit')
    receipts=value.get('registered_artifact_receipts',{})
    if not isinstance(receipts,dict):raise ValueError('Artifact registry object required')
    for identifier,receipt in receipts.items():
        _text(identifier,'receipt ID');_shape(receipt,('path','sha256'))
        _text(receipt['path'],'receipt path',4000);_text(receipt['sha256'],'receipt digest',64)
        if not Path(receipt['path']).is_absolute() or not re.fullmatch('[0-9a-f]{64}',receipt['sha256']):
            raise ValueError('Invalid artifact registration')
    if 'acceptance_scope' in value:
        scope=value['acceptance_scope'];_shape(scope,('mode','authorization','expires_at','receivers'))
        if scope['mode']!='PROBE_ONLY':raise ValueError('Probe-only acceptance mode required')
        _text(scope['authorization'],'acceptance authorization provenance',2000)
        expiry=datetime.fromisoformat(scope['expires_at'].replace('Z','+00:00'))
        if expiry.tzinfo is None:raise ValueError('Acceptance expiry timezone required')
        if not isinstance(scope['receivers'],dict) or not 1<=len(scope['receivers'])<=4:raise ValueError('Bounded actual receivers required')
        for chat,source in scope['receivers'].items():
            _text(chat,'actual receiver ID')
            if chat in chats:raise ValueError('Acceptance cannot impersonate a production ID')
            _shape(source,('source_host_id','transcript_path','cwd','session_metadata_sha256'),('identity_status',))
            pending=(source.get('identity_status')=='NATIVE_ID_RETURNED_TRANSCRIPT_PENDING' and source['session_metadata_sha256'] is None)
            if (source['source_host_id']!=value['source_host_id'] or Path(source['cwd']).resolve()!=root.resolve()
                    or not Path(source['transcript_path']).is_absolute() or (not pending and (not isinstance(source['session_metadata_sha256'],str) or not re.fullmatch('[0-9a-f]{64}',source['session_metadata_sha256'])))):
                raise ValueError('Invalid acceptance source binding')
    return copy.deepcopy(dict(value))


def receiving_chat_ids(registry,now=None):
    """Execution scope, distinct from source chats. A probe scope excludes production."""
    scope=registry.get('acceptance_scope')
    if scope is None:return list(registry['allowed_receiving_chat_ids'])
    expiry=datetime.fromisoformat(scope['expires_at'].replace('Z','+00:00'))
    if (now or datetime.now(timezone.utc))>=expiry:return []
    return list(scope['receivers'])
